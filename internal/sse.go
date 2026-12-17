package internal

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"time"

	"github.com/launchdarkly/eventsource"
)

const (
	// defaultSSEInitialRetry is the delay before the first retry. It doubles after each failure, up to
	// defaultSSEMaxRetry.
	defaultSSEInitialRetry = time.Second
	defaultSSEMaxRetry     = 30 * time.Second
	// sseJitterRatio randomizes retry delays, so many providers do not reconnect at the same moment after an outage.
	sseJitterRatio = 0.5
	// sseIdleTimeout is how long nothing at all may arrive before we treat the connection as dead and reconnect.
	sseIdleTimeout = 150 * time.Second
	// defaultSSEBackoffResetAfter is how long a connection must stay open before the retry delay starts over.
	defaultSSEBackoffResetAfter = 60 * time.Second

	// sseDrainLimit is the longest we wait for the stream to finish closing; after that we give up on it.
	sseDrainLimit = 2 * time.Second

	redactedQuery = "?<redacted>"
)

// SSEOptions tunes RunSSE. The zero value works.
type SSEOptions struct {
	// Client sends the stream request. It must not set Timeout, which would cut the long-lived stream.
	// Nil means a default client.
	Client *http.Client
	// InitialRetry and MaxRetry bound the delay between connection attempts: it starts at InitialRetry and
	// doubles up to MaxRetry.
	InitialRetry time.Duration
	MaxRetry     time.Duration
	// BackoffResetAfter is how long a connection must stay open before the delay starts over at InitialRetry.
	BackoffResetAfter time.Duration
}

func (o SSEOptions) withDefaults() SSEOptions {
	if o.Client == nil {
		o.Client = &http.Client{}
	}
	if o.InitialRetry <= 0 {
		o.InitialRetry = defaultSSEInitialRetry
	}
	if o.MaxRetry < o.InitialRetry {
		o.MaxRetry = max(defaultSSEMaxRetry, o.InitialRetry)
	}
	if o.BackoffResetAfter <= 0 {
		o.BackoffResetAfter = defaultSSEBackoffResetAfter
	}
	return o
}

// RunSSE keeps an SSE connection to rawURL open until ctx is cancelled. To shut down, cancel ctx and wait
// for the returned channel to close.
//
// A connection that cannot be opened, or that drops, is retried with growing delays and never given up,
// because the stream is usually only down temporarily. onConnected is called on every successful connection,
// onDisconnected whenever an established connection ends before ctx is cancelled. onMessage is called for
// every parsed message, whatever its type. None of them may block.
//
// rawURL holds the stream credentials in its query, so it is only ever logged in masked form (see MaskURL).
func RunSSE(
	ctx context.Context, rawURL string, opts SSEOptions,
	onConnected, onDisconnected func(), onMessage func(SSEMessage),
) <-chan struct{} {
	opts = opts.withDefaults()
	done := make(chan struct{})
	go func() {
		defer close(done)
		backoff := &sseBackoff{initial: opts.InitialRetry, max: opts.MaxRetry, delay: opts.InitialRetry}
		for {
			if !runConnection(ctx, rawURL, opts, backoff, onConnected, onMessage) {
				return
			}
			if onDisconnected != nil {
				onDisconnected()
			}
			wait := backoff.next()
			slog.Info("sse: reconnecting", "url", MaskURL(rawURL), "retry_in", wait)
			if !sleepCtx(ctx, wait) {
				return
			}
		}
	}()
	return done
}

// runConnection connects (retrying), handles messages until the connection ends, and reports whether it ended
// by itself (true) rather than because ctx was cancelled (false).
func runConnection(
	ctx context.Context, rawURL string, opts SSEOptions, backoff *sseBackoff,
	onConnected func(), onMessage func(SSEMessage),
) bool {
	// cancelling the per-connection context releases the connection once the stream has ended
	connCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream := connectWithRetry(connCtx, rawURL, opts, backoff)
	if stream == nil {
		return false
	}
	connectedAt := time.Now()
	slog.Info("sse: connected", "url", MaskURL(rawURL))
	if onConnected != nil {
		onConnected()
	}
	if !consumeUntilDone(ctx, stream, onMessage) || ctx.Err() != nil {
		slog.Info("sse: closed", "url", MaskURL(rawURL))
		return false
	}
	if time.Since(connectedAt) >= opts.BackoffResetAfter {
		backoff.reset()
	}
	slog.Warn("sse: disconnected", "url", MaskURL(rawURL))
	return true
}

// sseBackoff is the retry delay shared by connection attempts and reconnects: it doubles up to max and only
// starts over after a connection stayed open long enough, so a flapping stream is not retried every second.
type sseBackoff struct {
	initial, max, delay time.Duration
}

// next returns the jittered current delay and doubles it for the time after.
func (b *sseBackoff) next() time.Duration {
	d := withSSEJitter(b.delay)
	b.delay = min(b.delay*2, b.max)
	return d
}

func (b *sseBackoff) reset() { b.delay = b.initial }

// sleepCtx waits for d and reports false if ctx was cancelled first.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// connectWithRetry opens the stream, retrying until it connects or ctx is cancelled (then it returns nil).
// We retry ourselves because the library's own first-connection retry cannot be interrupted.
func connectWithRetry(ctx context.Context, rawURL string, opts SSEOptions, backoff *sseBackoff) *eventsource.Stream {
	for attempt := 1; ; attempt++ {
		stream, err := subscribe(ctx, rawURL, opts)
		if err == nil {
			return stream
		}
		if ctx.Err() != nil {
			return nil
		}
		wait := backoff.next()
		slog.Warn("sse: connection failed; retrying", "url", MaskURL(rawURL), "attempt", attempt,
			"retry_in", wait, "error", describeError(err))
		if !sleepCtx(ctx, wait) {
			return nil
		}
	}
}

// withSSEJitter shortens d by a random share of up to sseJitterRatio, like the library does for its own retries,
// because our retries would otherwise all fire at the same moment after an outage.
func withSSEJitter(d time.Duration) time.Duration {
	spread := int64(float64(d) * sseJitterRatio)
	if spread <= 0 {
		return d
	}
	return d - time.Duration(rand.Int64N(spread))
}

// subscribe opens the stream once. The library does not reconnect it: any error after connecting closes the
// stream, so RunSSE sees the disconnect and reconnects itself. The library also watches ctx: once it is
// cancelled, the stream closes itself and the error handler is no longer called.
func subscribe(ctx context.Context, rawURL string, opts SSEOptions) (*eventsource.Stream, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	return eventsource.SubscribeWithRequestAndOptions(req,
		eventsource.StreamOptionHTTPClient(opts.Client),
		eventsource.StreamOptionReadTimeout(sseIdleTimeout),
		// the handler replaces the Errors channel, so nothing needs draining
		eventsource.StreamOptionErrorHandler(func(err error) eventsource.StreamErrorHandlerResult {
			slog.Warn("sse: stream error", "url", MaskURL(rawURL), "error", describeError(err))
			return eventsource.StreamErrorHandlerResult{CloseNow: true}
		}),
	)
}

// consumeUntilDone handles messages until the stream ends by itself (true) or ctx is cancelled (false). On
// cancel it waits for the stream to close, so the connection is gone when RunSSE returns; the wait is bounded
// so Shutdown cannot hang.
func consumeUntilDone(ctx context.Context, stream *eventsource.Stream, onMessage func(SSEMessage)) bool {
	if handleUntilDone(ctx, stream.Events, onMessage) {
		return true
	}
	// the library already closes the stream when ctx is cancelled; Close is idempotent and makes that explicit
	stream.Close()
	limit := time.NewTimer(sseDrainLimit)
	defer limit.Stop()
	if !drainEvents(stream.Events, limit.C) {
		slog.Warn("sse: stream did not finish closing; abandoning it")
	}
	return false
}

// handleUntilDone handles messages until the channel closes (true) or ctx is cancelled (false).
func handleUntilDone(ctx context.Context, events <-chan eventsource.Event, onMessage func(SSEMessage)) bool {
	for {
		select {
		case ev, ok := <-events:
			if !ok {
				return true
			}
			// select picks at random when both are ready; a stopped stream must not trigger a fetch
			if ctx.Err() != nil {
				return false
			}
			handleMessage(ev, onMessage)
		case <-ctx.Done():
			return false
		}
	}
}

func handleMessage(ev eventsource.Event, onMessage func(SSEMessage)) {
	msg, ok := ParseSSEMessage(ev.Data())
	if !ok {
		slog.Debug("sse: unparseable message; ignoring", "event", ev.Event())
		return
	}
	slog.Debug("sse: message received", "event", ev.Event(), "type", msg.Type)
	if onMessage != nil {
		onMessage(msg)
	}
}

// drainEvents discards events after shutdown until the channel closes (true) or timeout fires (false).
func drainEvents(events <-chan eventsource.Event, timeout <-chan time.Time) bool {
	for {
		select {
		case _, ok := <-events:
			if !ok {
				return true
			}
		case <-timeout:
			return false
		}
	}
}

// MaskURL drops the query, fragment and user info, where the credentials are, so the result is safe to
// log. A removed query shows as "?<redacted>".
func MaskURL(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return "<invalid url>"
	}
	masked := u.Scheme + "://" + u.Host + u.EscapedPath()
	if u.RawQuery != "" || u.ForceQuery {
		masked += redactedQuery
	}
	return masked
}

// describeError turns a stream error into a loggable string. net/http errors contain the full URL, so it is
// masked, and an HTTP error response is reduced to its status code.
func describeError(err error) string {
	var statusErr eventsource.SubscriptionError
	if errors.As(err, &statusErr) {
		return fmt.Sprintf("unexpected HTTP status %d", statusErr.Code)
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return fmt.Sprintf("%s %s: %v", urlErr.Op, MaskURL(urlErr.URL), urlErr.Err)
	}
	return err.Error()
}
