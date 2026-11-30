package internal

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPoll_NotModified(t *testing.T) {
	successChan := make(chan FetchResult, 8)
	failureChan := make(chan string, 8)
	ctx, cancel := context.WithCancel(context.Background())
	doneChan := Poll(ctx,
		func(_ context.Context) (FetchResult, error) { return FetchResult{Status: 304}, nil },
		successChan, failureChan, 10*time.Millisecond)
	time.Sleep(35 * time.Millisecond)
	cancel()
	<-doneChan

	assert.Greater(t, len(successChan), 0, "should have at least one success on 304")
	for res := range successChan {
		assert.Empty(t, res.Body, "304 should produce empty body")
	}
	assert.Equal(t, 0, len(failureChan))
}

func TestPoll_Success_CarriesBody(t *testing.T) {
	const body = `{"flags":{}}`
	successChan := make(chan FetchResult, 8)
	failureChan := make(chan string, 8)
	ctx, cancel := context.WithCancel(context.Background())
	doneChan := Poll(ctx,
		func(_ context.Context) (FetchResult, error) {
			return FetchResult{Status: 200, Body: body}, nil
		},
		successChan, failureChan, 10*time.Millisecond)
	time.Sleep(25 * time.Millisecond)
	cancel()
	<-doneChan

	assert.Greater(t, len(successChan), 0)
	for got := range successChan {
		assert.Equal(t, body, got.Body)
	}
	assert.Equal(t, 0, len(failureChan))
}

func TestPoll_RateLimited_Silent(t *testing.T) {
	successChan := make(chan FetchResult, 8)
	failureChan := make(chan string, 8)
	ctx, cancel := context.WithCancel(context.Background())
	doneChan := Poll(ctx,
		func(_ context.Context) (FetchResult, error) { return FetchResult{Status: 429}, nil },
		successChan, failureChan, 10*time.Millisecond)
	time.Sleep(25 * time.Millisecond)
	cancel()
	<-doneChan

	for range successChan {
		t.Fatal("expected no success messages")
	}
	for range failureChan {
		t.Fatal("expected no failure messages")
	}
}

// A skipped fetch made no request, so it is neither a success (which would reset the staleness
// grace timer) nor a failure (it learned nothing about the CDN).
func TestPoll_SkippedResult_EmitsNothing(t *testing.T) {
	successChan := make(chan FetchResult, 8)
	failureChan := make(chan string, 8)
	ctx, cancel := context.WithCancel(context.Background())
	doneChan := Poll(ctx,
		func(_ context.Context) (FetchResult, error) { return FetchResult{Status: StatusSkipped}, nil },
		successChan, failureChan, 10*time.Millisecond)
	time.Sleep(25 * time.Millisecond)
	cancel()
	<-doneChan

	for range successChan {
		t.Fatal("expected no success messages")
	}
	for range failureChan {
		t.Fatal("expected no failure messages")
	}
}

func TestPoll_NonSuccess_EmitsFailure(t *testing.T) {
	successChan := make(chan FetchResult, 8)
	failureChan := make(chan string, 8)
	ctx, cancel := context.WithCancel(context.Background())
	doneChan := Poll(ctx,
		func(_ context.Context) (FetchResult, error) { return FetchResult{Status: 503}, nil },
		successChan, failureChan, 10*time.Millisecond)
	time.Sleep(25 * time.Millisecond)
	cancel()
	<-doneChan

	assert.Equal(t, 0, len(successChan))
	assert.Greater(t, len(failureChan), 0)
	for r := range failureChan {
		assert.Contains(t, r, "503")
	}
}

func TestPoll_CancelInterruptsInFlightFetch(t *testing.T) {
	startedChan := make(chan struct{})
	successChan := make(chan FetchResult, 8)
	failureChan := make(chan string, 8)
	ctx, cancel := context.WithCancel(context.Background())
	doneChan := Poll(ctx,
		func(ctx context.Context) (FetchResult, error) {
			close(startedChan)
			<-ctx.Done()
			return FetchResult{}, ctx.Err()
		},
		successChan, failureChan, 10*time.Millisecond)
	<-startedChan
	cancel()
	select {
	case <-doneChan:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Poll did not return within 500ms after ctx cancel")
	}
}

// providers.md 2.1.1: a tick that finds a fetch in flight is skipped and has no observable
// effect. Reporting it as a success would reset the caller's staleness grace timer on every
// tick, holding the provider READY for the whole of a CDN outage.
func TestPoll_SkippedTick_EmitsNothing(t *testing.T) {
	successChan := make(chan FetchResult, 8)
	failureChan := make(chan string, 8)
	ctx, cancel := context.WithCancel(context.Background())
	doneChan := Poll(ctx,
		func(_ context.Context) (FetchResult, error) { return FetchResult{}, ErrFetchInFlight },
		successChan, failureChan, 10*time.Millisecond)
	time.Sleep(35 * time.Millisecond)
	cancel()
	<-doneChan

	for range successChan {
		t.Fatal("a skipped tick must not report success; that would reset the grace timer")
	}
	for range failureChan {
		t.Fatal("a skipped tick must not report failure; it learned nothing about the CDN")
	}
}

// pollerHarness runs a Poller over a counting fetch and stops it on cleanup.
type pollerHarness struct {
	poller      *Poller
	fetches     atomic.Int32
	successChan chan FetchResult
	failureChan chan string
	done        <-chan struct{}
	cancel      context.CancelFunc
}

// startPoller runs a Poller whose fetch returns 304 unless fetch is given; isNewer may be nil.
func startPoller(
	t *testing.T, interval time.Duration, fetch func(context.Context) (FetchResult, error), isNewer func(int64) bool,
) *pollerHarness {
	t.Helper()
	h := &pollerHarness{successChan: make(chan FetchResult, 64), failureChan: make(chan string, 64)}
	counted := func(ctx context.Context) (FetchResult, error) {
		h.fetches.Add(1)
		if fetch != nil {
			return fetch(ctx)
		}
		return FetchResult{Status: 304}, nil
	}
	h.poller = NewPoller(counted, isNewer, h.successChan, h.failureChan, interval)
	ctx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	h.done = h.poller.Start(ctx)
	t.Cleanup(h.stop)
	return h
}

func (h *pollerHarness) stop() {
	h.cancel()
	<-h.done
}

// gatedFetch blocks every fetch until release is closed, signaling entered as each one starts, and records
// the largest number of fetches that ever ran at once.
type gatedFetch struct {
	entered chan struct{}
	release chan struct{}
	running atomic.Int32
	maxSeen atomic.Int32
}

func newGatedFetch() *gatedFetch {
	return &gatedFetch{entered: make(chan struct{}, 16), release: make(chan struct{})}
}

func (g *gatedFetch) fetch(_ context.Context) (FetchResult, error) {
	n := g.running.Add(1)
	defer g.running.Add(-1)
	for {
		seen := g.maxSeen.Load()
		if n <= seen || g.maxSeen.CompareAndSwap(seen, n) {
			break
		}
	}
	g.entered <- struct{}{}
	<-g.release
	return FetchResult{Status: 304}, nil
}

func TestPoller_SetInterval_SpeedsUpTicks(t *testing.T) {
	h := startPoller(t, time.Hour, nil, nil)
	time.Sleep(30 * time.Millisecond)
	require.Equal(t, int32(0), h.fetches.Load(), "an hour-long interval must not tick yet")

	h.poller.SetInterval(10 * time.Millisecond)

	assert.Eventually(t, func() bool { return h.fetches.Load() >= 3 }, 2*time.Second, 5*time.Millisecond)
}

func TestPoller_SetInterval_SlowsDownTicks(t *testing.T) {
	h := startPoller(t, 10*time.Millisecond, nil, nil)
	require.Eventually(t, func() bool { return h.fetches.Load() >= 2 }, 2*time.Second, 5*time.Millisecond)

	h.poller.SetInterval(time.Hour)
	time.Sleep(30 * time.Millisecond) // lets a tick already in flight settle
	settled := h.fetches.Load()

	time.Sleep(100 * time.Millisecond)
	assert.Equal(t, settled, h.fetches.Load(), "no tick may follow once the interval is an hour")
}

func TestPoller_SetInterval_LatestWins(t *testing.T) {
	h := startPoller(t, time.Hour, nil, nil)
	// the loop may not have consumed the first value yet; only the last one may take effect
	h.poller.SetInterval(time.Hour)
	h.poller.SetInterval(10 * time.Millisecond)

	assert.Eventually(t, func() bool { return h.fetches.Load() >= 2 }, 2*time.Second, 5*time.Millisecond)
}

func TestPoller_RequestOutOfBandFetch_FetchesAtOnce(t *testing.T) {
	h := startPoller(t, time.Hour, nil, nil)

	h.poller.RequestOutOfBandFetch(0, false)

	select {
	case res := <-h.successChan:
		assert.True(t, res.IsNotModified(), "the re-fetch result is reported like a poll result")
	case <-time.After(2 * time.Second):
		t.Fatal("re-fetch reported no result")
	}
	assert.Equal(t, int32(1), h.fetches.Load())
}

// providers.md 2.1.1: a tick that finds a fetch running issues no request and emits nothing.
func TestPoller_TickDuringRunningFetchIsSkipped(t *testing.T) {
	g := newGatedFetch()
	h := startPoller(t, 5*time.Millisecond, g.fetch, nil)
	<-g.entered

	time.Sleep(50 * time.Millisecond) // about ten ticks fire while the fetch is held
	assert.Equal(t, int32(1), h.fetches.Load(), "ticks during a running fetch must be skipped")
	close(g.release)

	require.Eventually(t, func() bool { return h.fetches.Load() >= 3 }, 2*time.Second, 5*time.Millisecond,
		"ticks resume once the fetch completes")
	assert.Equal(t, int32(1), g.maxSeen.Load(), "fetches must never overlap")
}

func TestPoller_RequestOutOfBandFetch_CoalescesBehindARunningFetch(t *testing.T) {
	g := newGatedFetch()
	h := startPoller(t, time.Hour, g.fetch, nil)

	h.poller.RequestOutOfBandFetch(0, false)
	<-g.entered
	h.poller.RequestOutOfBandFetch(100, true)
	h.poller.RequestOutOfBandFetch(0, false)
	h.poller.RequestOutOfBandFetch(50, true)
	close(g.release)

	require.Eventually(t, func() bool { return h.fetches.Load() == 2 }, 2*time.Second, 5*time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int32(2), h.fetches.Load(), "the running fetch plus one coalesced follow-up, no more")
	assert.Equal(t, int32(1), g.maxSeen.Load(), "the follow-up must wait for the running fetch")
}

func TestPoller_DeferredRefetch(t *testing.T) {
	const committed = 100
	tests := []struct {
		name        string
		announced   []int64 // requests made while the first fetch runs; -1 means unknown
		wantFetches int32
	}{
		{"dropped when the committed config is as new", []int64{committed}, 1},
		{"dropped when the committed config is newer", []int64{committed - 1}, 1},
		{"issued when the announced config is newer", []int64{committed + 1}, 2},
		{"issued when the announced time is unknown", []int64{-1}, 2},
		{"the highest announced time is kept", []int64{committed + 1, committed - 1}, 2},
		{"unknown outranks a known time", []int64{committed, -1}, 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := newGatedFetch()
			h := startPoller(t, time.Hour, g.fetch, func(at int64) bool { return at > committed })

			h.poller.RequestOutOfBandFetch(0, false)
			<-g.entered
			for _, at := range tt.announced {
				h.poller.RequestOutOfBandFetch(at, at >= 0)
			}
			close(g.release)

			time.Sleep(50 * time.Millisecond)
			assert.Equal(t, tt.wantFetches, h.fetches.Load())
		})
	}
}

// A fetch that made no request (Retry-After window) keeps a re-fetch pending without retrying it in a loop;
// the next fetch that reaches the CDN issues it.
func TestPoller_SkippedFetchKeepsTheRefetchPending(t *testing.T) {
	var calls atomic.Int32
	h := startPoller(t, time.Hour, func(_ context.Context) (FetchResult, error) {
		if calls.Add(1) == 1 {
			return FetchResult{Status: StatusSkipped}, nil
		}
		return FetchResult{Status: 304}, nil
	}, nil)

	h.poller.RequestOutOfBandFetch(0, false)
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, int32(1), h.fetches.Load(), "a skipped re-fetch must not be retried at once")
	assert.Empty(t, h.successChan, "a skipped fetch emits nothing")

	h.poller.SetInterval(20 * time.Millisecond) // the next tick reaches the CDN
	require.Eventually(t, func() bool { return h.fetches.Load() >= 3 }, 2*time.Second, 5*time.Millisecond,
		"the pending re-fetch follows the next fetch that reached the CDN")
}

func TestPoller_StopWaitsForTheRunningFetch(t *testing.T) {
	entered := make(chan struct{})
	var returned atomic.Bool
	h := startPoller(t, time.Hour, func(ctx context.Context) (FetchResult, error) {
		close(entered)
		<-ctx.Done()
		time.Sleep(20 * time.Millisecond)
		returned.Store(true)
		return FetchResult{}, ctx.Err()
	}, nil)
	h.poller.RequestOutOfBandFetch(0, false)
	<-entered

	h.stop()

	assert.True(t, returned.Load(), "the poller must not exit while its fetch is still running")
}

func TestPoller_SteeringAfterStopDoesNotPanicOrBlock(t *testing.T) {
	h := startPoller(t, time.Hour, nil, nil)
	h.stop()

	assert.NotPanics(t, func() {
		for range 5 {
			h.poller.SetInterval(time.Second)
			h.poller.RequestOutOfBandFetch(0, false)
		}
	})
	assert.Equal(t, int32(0), h.fetches.Load())
}

func TestPoller_ClosesBothChannelsOnStop(t *testing.T) {
	h := startPoller(t, time.Hour, nil, nil)
	h.stop()

	_, okSuccess := <-h.successChan
	_, okFailure := <-h.failureChan
	assert.False(t, okSuccess, "successChan must be closed after stop")
	assert.False(t, okFailure, "failureChan must be closed after stop")
}
