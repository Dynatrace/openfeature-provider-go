package internal

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"strconv"
	"sync"
	"time"
)

const (
	// DefaultPollInterval is the provider's poll cadence unless overridden. It applies while no SSE stream is
	// connected, so a missed change notification is caught quickly.
	DefaultPollInterval = 10 * time.Second
	// DefaultSSEConnectedPollInterval is the poll cadence while the SSE stream is connected & fetches are
	// successful: notifications indicate a change, so polling is only a safety net (providers.md 2.1).
	DefaultSSEConnectedPollInterval = 10 * time.Minute
	minPollInterval                 = time.Millisecond
)

// Poll launches a goroutine that drives periodic flag-config polling. It runs until ctx is
// cancelled, then returns. Returns a done channel that closes when the goroutine exits; the
// caller owns the context and shuts down by cancelling it then receiving from done.
//
// On each tick the goroutine calls fetchFlags(ctx) and emits to successChan
// or failureChan based on the result. Both channels are closed when polling
// exits, so receivers can detect shutdown via channel close.
//
// The ticker cadence is anchored to request initiation: time.NewTicker sends
// ticks at regular wall-clock intervals regardless of how long fetchFlags takes,
// so the effective cadence is fixed-rate (providers.md 2.1).
//
// A tick that finds a fetch still running is skipped and has no observable effect: it emits on
// neither channel, so it cannot reset the caller's staleness grace timer (providers.md 2.1.1).
func Poll(
	ctx context.Context,
	fetchFlags func(context.Context) (FetchResult, error),
	successChan chan<- FetchResult,
	failureChan chan<- string,
	interval time.Duration,
) <-chan struct{} {
	return NewPoller(fetchFlags, nil, successChan, failureChan, interval).Start(ctx)
}

// lastModifiedUnknown ranks above every announced time, so a re-fetch without one is never dropped
const lastModifiedUnknown = math.MaxInt64

// Poller drives periodic flag-config polling like Poll, and can also be steered while it runs: SetInterval
// changes the cadence and RequestOutOfBandFetch asks for a fetch outside it. Only one fetch runs at a time. The
// poll goroutine stays the only sender on, and the only closer of, successChan and failureChan.
type Poller struct {
	fetchFlags           func(context.Context) (FetchResult, error)
	isNewerThanCommitted func(epochSec int64) bool
	successChan          chan<- FetchResult
	failureChan          chan<- string
	interval             time.Duration

	// intervalMu makes replacing a pending interval atomic, so the latest SetInterval always wins
	intervalMu   sync.Mutex
	intervalChan chan time.Duration

	// pendingSseRefetchMu guards the one pending re-fetch, which keeps the highest announced time
	pendingSseRefetchMu  sync.Mutex
	hasPendingSseRefetch bool
	pendingSseRefetchAt  int64
	outOfBandFetchChan   chan struct{}
}

// NewPoller builds a Poller. fetchFlags must not wait for a fetch running elsewhere (CDNFetcher.TryFetch).
// isNewerThanCommitted lets a re-fetch deferred behind a running fetch be dropped once the committed config
// is at least as new as announced; nil never drops one.
func NewPoller(
	fetchFlags func(context.Context) (FetchResult, error),
	isNewerThanCommitted func(epochSec int64) bool,
	successChan chan<- FetchResult,
	failureChan chan<- string,
	interval time.Duration,
) *Poller {
	return &Poller{
		fetchFlags:           fetchFlags,
		isNewerThanCommitted: isNewerThanCommitted,
		successChan:          successChan,
		failureChan:          failureChan,
		interval:             clampInterval(interval),
		intervalChan:         make(chan time.Duration, 1),
		outOfBandFetchChan:   make(chan struct{}, 1),
	}
}

type fetchOutcome struct {
	result FetchResult
	err    error
}

// Start launches the poll goroutine and returns a channel that closes when it exits. It runs until ctx is
// cancelled; the caller shuts down by cancelling ctx and then receiving from the returned channel.
func (p *Poller) Start(ctx context.Context) <-chan struct{} {
	doneChan := make(chan struct{})
	go func() {
		defer close(doneChan)
		defer close(p.successChan)
		defer close(p.failureChan)
		ticker := time.NewTicker(p.interval)
		defer ticker.Stop()

		fetchDone := make(chan fetchOutcome, 1)
		fetchInFlight := false
		// announced time of the running re-fetch, put back if that fetch made no request
		var inFlightSseRefetchAt *int64
		submit := func(announced *int64) {
			fetchInFlight, inFlightSseRefetchAt = true, announced
			go func() {
				result, err := p.fetchFlags(ctx)
				fetchDone <- fetchOutcome{result, err}
			}()
		}
		for {
			select {
			case <-ticker.C:
				if fetchInFlight {
					slog.Debug("fetch already in flight; skipping poll tick")
					continue
				}
				submit(nil)
			case d := <-p.intervalChan:
				// Reset re-anchors the cadence: the next tick is one new interval from now
				ticker.Reset(d)
			case <-p.outOfBandFetchChan:
				if fetchInFlight {
					continue // it follows the running fetch
				}
				if at, ok := p.takePendingSseRefetch(); ok {
					submit(&at)
				}
			case outcome := <-fetchDone:
				fetchInFlight = false
				requested := handleResult(ctx, outcome.result, outcome.err, p.successChan, p.failureChan)
				if !requested {
					// re-issuing now would spin inside a Retry-After window; the next real fetch issues it
					if inFlightSseRefetchAt != nil {
						p.mergePendingSseRefetch(*inFlightSseRefetchAt)
					}
					inFlightSseRefetchAt = nil
					continue
				}
				inFlightSseRefetchAt = nil
				p.issuePendingSseRefetch(submit)
			case <-ctx.Done():
				if fetchInFlight {
					<-fetchDone
				}
				return
			}
		}
	}()
	return doneChan
}

// issuePendingSseRefetch submits the re-fetch that waited behind the fetch that just completed, unless that
// fetch already committed a config at least as new as announced.
func (p *Poller) issuePendingSseRefetch(submit func(*int64)) {
	at, ok := p.takePendingSseRefetch()
	if !ok {
		return
	}
	if at != lastModifiedUnknown && p.isNewerThanCommitted != nil && !p.isNewerThanCommitted(at) {
		slog.Debug("dropping deferred re-fetch; the committed config is at least as new")
		return
	}
	slog.Debug("issuing deferred re-fetch")
	submit(&at)
}

// SetInterval changes the poll cadence. It returns at once and the latest value wins; the next tick is one
// new interval away. Safe to call from any goroutine, including after the poller has stopped.
func (p *Poller) SetInterval(d time.Duration) {
	d = clampInterval(d)
	p.intervalMu.Lock()
	defer p.intervalMu.Unlock()
	select {
	case <-p.intervalChan:
	default:
	}
	p.intervalChan <- d
}

// RequestOutOfBandFetch asks for a fetch outside the cadence, announcing the config time in epoch seconds if known.
// It returns at once. A fetch starts right away unless one is running; then requests coalesce into one that
// follows it. Safe to call from any goroutine, including after the poller has stopped.
func (p *Poller) RequestOutOfBandFetch(announcedLastModified int64, known bool) {
	if !known {
		announcedLastModified = lastModifiedUnknown
	}
	p.mergePendingSseRefetch(announcedLastModified)
	select {
	case p.outOfBandFetchChan <- struct{}{}:
	default:
	}
}

func (p *Poller) mergePendingSseRefetch(at int64) {
	p.pendingSseRefetchMu.Lock()
	defer p.pendingSseRefetchMu.Unlock()
	if !p.hasPendingSseRefetch || at > p.pendingSseRefetchAt {
		p.pendingSseRefetchAt = at
	}
	p.hasPendingSseRefetch = true
}

func (p *Poller) takePendingSseRefetch() (int64, bool) {
	p.pendingSseRefetchMu.Lock()
	defer p.pendingSseRefetchMu.Unlock()
	at, ok := p.pendingSseRefetchAt, p.hasPendingSseRefetch
	p.hasPendingSseRefetch = false
	return at, ok
}

func clampInterval(d time.Duration) time.Duration {
	if d < minPollInterval {
		return minPollInterval
	}
	return d
}

// handleResult emits a fetch outcome and returns whether the fetch reached the CDN.
func handleResult(
	ctx context.Context,
	result FetchResult,
	err error,
	successChan chan<- FetchResult,
	failureChan chan<- string,
) bool {
	if ctx.Err() != nil {
		slog.Debug("fetch: context cancelled; discarding result")
		return false
	}

	if errors.Is(err, ErrFetchInFlight) {
		slog.Debug("fetch already in flight; skipping")
		return false
	}

	if err != nil {
		if errors.Is(err, context.Canceled) {
			slog.Debug("fetch: context cancelled; discarding result")
			return false
		}
		slog.Warn("fetch failed", "error", err)
		emit(ctx, failureChan, err.Error())
		return true
	}

	// No request was made, so the tick is neither a success nor a failure (providers.md 2.1.1).
	if result.IsSkipped() {
		slog.Debug("fetch: inside Retry-After window; skipping")
		return false
	}

	if result.IsNotModified() {
		slog.Debug("fetch: flags not modified")
		emit(ctx, successChan, result)
		return true
	}

	if result.IsRateLimited() {
		slog.Debug("fetch: cdn returned 429; serving cached values")
		return true
	}

	if !result.IsSuccess() {
		slog.Warn("fetch: non-success response", "status", result.Status)
		emit(ctx, failureChan, "HTTP "+strconv.Itoa(result.Status))
		return true
	}

	if result.Body == "" {
		slog.Warn("fetch: empty response body")
		emit(ctx, failureChan, "empty response body")
		return true
	}

	emit(ctx, successChan, result)
	return true
}

// pollMsg is the type set emit delivers: a FetchResult on successChan or a reason string on failureChan.
type pollMsg interface{ string | FetchResult }

func emit[T pollMsg](ctx context.Context, targetChan chan<- T, msg T) {
	select {
	case targetChan <- msg:
	case <-ctx.Done():
	}
}
