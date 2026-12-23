package internal

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	sseTestTimeout = 5 * time.Second
	// a credential that must never reach a log line
	sseSecret = "SECRET-STREAM-TOKEN"
)

// fastRetry keeps retry loops quick in tests.
var fastRetry = SSEOptions{InitialRetry: 5 * time.Millisecond, MaxRetry: 20 * time.Millisecond}

// syncBuffer is a bytes.Buffer safe for the concurrent writes slog makes from several goroutines.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// captureLogs routes the default slog logger into a buffer for the test.
func captureLogs(t *testing.T) *syncBuffer {
	t.Helper()
	out := &syncBuffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(out, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return out
}

// streamServer answers every request with an open event stream, optionally failing the first failFirst
// requests with a 503.
type streamServer struct {
	*httptest.Server
	requests  atomic.Int32
	failFirst int32
}

func newStreamServer(t *testing.T, failFirst int32) *streamServer {
	t.Helper()
	s := &streamServer{failFirst: failFirst}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.requests.Add(1) <= s.failFirst {
			http.Error(w, "stream unavailable, body mentions "+sseSecret, http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	t.Cleanup(s.Close)
	return s
}

// droppableServer serves open event streams that dropAll ends; while refuse is set it answers 503.
type droppableServer struct {
	*httptest.Server
	requests atomic.Int32
	refuse   atomic.Bool
	// sendEvent writes one event per connection; the library counts the stream healthy only once one arrives
	sendEvent atomic.Bool
	mu        sync.Mutex
	drop      chan struct{}
}

func newDroppableServer(t *testing.T) *droppableServer {
	t.Helper()
	s := &droppableServer{drop: make(chan struct{})}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.requests.Add(1)
		if s.refuse.Load() {
			http.Error(w, "stream unavailable", http.StatusServiceUnavailable)
			return
		}
		s.mu.Lock()
		drop := s.drop
		s.mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		if s.sendEvent.Load() {
			_, _ = fmt.Fprint(w, "data: {}\n\n")
		}
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
		case <-drop:
		}
	}))
	t.Cleanup(s.Close)
	return s
}

// dropAll ends every open stream.
func (s *droppableServer) dropAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	close(s.drop)
	s.drop = make(chan struct{})
}

// runSSE starts RunSSE and stops it on cleanup; connected receives one value per onConnected call.
// onMessage may be nil.
func runSSE(
	t *testing.T, rawURL string, opts SSEOptions, onMessage func(SSEMessage),
) (connected <-chan struct{}, stop func()) {
	t.Helper()
	connected, _, stop = runSSELifecycle(t, rawURL, opts, onMessage)
	return connected, stop
}

// runSSELifecycle is runSSE that also reports each onDisconnected call.
func runSSELifecycle(
	t *testing.T, rawURL string, opts SSEOptions, onMessage func(SSEMessage),
) (connected, disconnected <-chan struct{}, stop func()) {
	t.Helper()
	ch := make(chan struct{}, 64)
	dch := make(chan struct{}, 64)
	ctx, cancel := context.WithCancel(context.Background())
	done := RunSSE(ctx, rawURL, opts, func() { ch <- struct{}{} }, func() { dch <- struct{}{} }, onMessage)
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			select {
			case <-done:
			case <-time.After(sseTestTimeout):
				t.Error("RunSSE did not stop after its context was cancelled")
			}
		})
	}
	t.Cleanup(stop)
	return ch, dch, stop
}

// await fails the test unless ch delivers within sseTestTimeout.
func await(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(sseTestTimeout):
		t.Fatal(what)
	}
}

func TestRunSSE_DropIsReportedAndReconnected(t *testing.T) {
	srv := newDroppableServer(t)
	connected, disconnected, _ := runSSELifecycle(t, srv.URL, fastRetry, nil)
	await(t, connected, "not connected")

	srv.dropAll()

	await(t, disconnected, "the drop was not reported")
	await(t, connected, "not reconnected")
	assert.Equal(t, int32(2), srv.requests.Load())
	assert.Empty(t, disconnected, "one drop, one disconnect")
}

func TestRunSSE_RefusedReconnectsAreRetriedWithoutFurtherDisconnects(t *testing.T) {
	srv := newDroppableServer(t)
	connected, disconnected, _ := runSSELifecycle(t, srv.URL, fastRetry, nil)
	await(t, connected, "not connected")

	srv.refuse.Store(true)
	srv.dropAll()
	await(t, disconnected, "the drop was not reported")
	require.Eventually(t, func() bool { return srv.requests.Load() >= 4 }, sseTestTimeout, 5*time.Millisecond,
		"refused reconnects are retried")
	srv.refuse.Store(false)

	await(t, connected, "not reconnected once the stream was available again")
	assert.Empty(t, disconnected, "a refused reconnect is not another disconnect")
}

func TestRunSSE_UnreachableStreamReportsNeitherConnectNorDisconnect(t *testing.T) {
	connected, disconnected, _ := runSSELifecycle(t, "http://127.0.0.1:1/sse", fastRetry, nil)

	assert.Never(t, func() bool { return len(connected) > 0 || len(disconnected) > 0 }, 100*time.Millisecond,
		5*time.Millisecond)
}

func TestRunSSE_StopIsNotADisconnect(t *testing.T) {
	srv := newDroppableServer(t)
	connected, disconnected, stop := runSSELifecycle(t, srv.URL, fastRetry, nil)
	await(t, connected, "not connected")

	stop()

	assert.Empty(t, disconnected)
}

func TestRunSSE_StopDuringReconnectBackoffIsPrompt(t *testing.T) {
	srv := newDroppableServer(t)
	// the reconnect waits far longer than the test: cancel must interrupt it
	connected, disconnected, stop := runSSELifecycle(t, srv.URL, SSEOptions{InitialRetry: time.Hour, MaxRetry: time.Hour}, nil)
	await(t, connected, "not connected")
	srv.dropAll()
	await(t, disconnected, "the drop was not reported")

	start := time.Now()
	stop()

	assert.Less(t, time.Since(start), time.Second)
	assert.Equal(t, int32(1), srv.requests.Load(), "no reconnect after stop")
}

func TestRunSSE_BackoffStartsOverOnlyAfterAHealthyStream(t *testing.T) {
	const drops = 8
	// with the backoff carried over, the last reconnect waits at least 20ms * 2^7 / 2 = 1.28s
	opts := SSEOptions{InitialRetry: 20 * time.Millisecond, MaxRetry: time.Hour}
	reconnectsQuickly := func(t *testing.T, resetAfter time.Duration) bool {
		srv := newDroppableServer(t)
		srv.sendEvent.Store(true)
		opts := opts
		opts.BackoffResetAfter = resetAfter
		connected, _, _ := runSSELifecycle(t, srv.URL, opts, nil)
		await(t, connected, "not connected")
		start := time.Now()
		for range drops {
			srv.dropAll()
			select {
			case <-connected:
			case <-time.After(2 * time.Second):
				return false
			}
		}
		return time.Since(start) < time.Second
	}

	t.Run("a stream healthy for long enough resets it", func(t *testing.T) {
		assert.True(t, reconnectsQuickly(t, time.Nanosecond))
	})
	t.Run("quick drops keep doubling it", func(t *testing.T) {
		assert.False(t, reconnectsQuickly(t, time.Hour))
	})
}

func TestRunSSE_ConnectsAndCallsOnConnectedOnce(t *testing.T) {
	srv := newStreamServer(t, 0)
	connected, _ := runSSE(t, srv.URL, SSEOptions{}, nil)

	select {
	case <-connected:
	case <-time.After(sseTestTimeout):
		t.Fatal("onConnected was not called")
	}
	require.Never(t, func() bool { return srv.requests.Load() > 1 || len(connected) > 0 }, 100*time.Millisecond,
		5*time.Millisecond, "one connection, no reconnect churn, and onConnected is called once")
}

func TestRunSSE_RetriesAnUnavailableStreamUntilItConnects(t *testing.T) {
	srv := newStreamServer(t, 3)
	connected, _ := runSSE(t, srv.URL, fastRetry, nil)

	select {
	case <-connected:
	case <-time.After(sseTestTimeout):
		t.Fatal("never connected after the stream became available")
	}
	assert.Equal(t, int32(4), srv.requests.Load(), "three refused attempts, then the connection")
}

func TestRunSSE_NeverConnectedStillStopsPromptlyOnCancel(t *testing.T) {
	srv := newStreamServer(t, 1<<30)
	// a retry delay far longer than the test: cancel must interrupt the wait, not outlive it
	_, stop := runSSE(t, srv.URL, SSEOptions{InitialRetry: time.Hour, MaxRetry: time.Hour}, nil)
	require.Eventually(t, func() bool { return srv.requests.Load() >= 1 }, sseTestTimeout, 5*time.Millisecond)

	stop()
}

// eventsource before v1.11.1 could deadlock when a stream was closed while it held a decoded event; events
// that never stop arriving make that likely. A hung stream is abandoned after sseDrainLimit, so every stop must
// finish well before that. Keep this test as a regression guard when changing the eventsource version.
func TestRunSSE_StopsWhileEventsKeepArriving(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)
		flusher.Flush()
		for i := 0; r.Context().Err() == nil; i++ {
			if _, err := fmt.Fprintf(w, "data: {\"type\":\"refetchConfig\",\"n\":%d}\n\n", i); err != nil {
				return
			}
			flusher.Flush()
		}
	}))
	t.Cleanup(srv.Close)

	for i := range 100 {
		connected, stop := runSSE(t, srv.URL, SSEOptions{}, func(SSEMessage) {})
		select {
		case <-connected:
		case <-time.After(sseTestTimeout):
			t.Fatal("not connected")
		}
		time.Sleep(time.Duration(i%5) * time.Millisecond) // vary how long events flow before stopping
		start := time.Now()
		stop()
		require.Less(t, time.Since(start), sseDrainLimit/2, "iteration %d: the stream must close, not be abandoned", i)
	}
}

func TestRunSSE_ParsedMessagesReachOnMessage(t *testing.T) {
	frames := []string{
		`data: {"type":"refetchConfig","etag":"\"v2\"","lastModified":1}`,
		`event: msg` + "\n" + `data: {"data":"{\"type\":\"refetchConfig\",\"lastModified\":2}"}`,
		`data: {"type":"unknownType","lastModified":9}`,
		`data: not-json`,
		`: keep-alive`,
		`data: {"type":"refetchConfig"}`,
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		for _, frame := range frames {
			_, _ = fmt.Fprint(w, frame+"\n\n")
		}
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	got := make(chan SSEMessage, 8)
	runSSE(t, srv.URL, SSEOptions{}, func(msg SSEMessage) { got <- msg })

	for _, want := range []SSEMessage{
		{Type: SSETypeRefetchConfig, LastModified: 1, HasLastModified: true},
		{Type: SSETypeRefetchConfig, LastModified: 2, HasLastModified: true},
		{Type: "unknownType", LastModified: 9, HasLastModified: true},
		{Type: SSETypeRefetchConfig},
	} {
		select {
		case msg := <-got:
			assert.Equal(t, want, msg)
		case <-time.After(sseTestTimeout):
			t.Fatalf("expected message %+v", want)
		}
	}
	assert.Never(t, func() bool { return len(got) > 0 }, 100*time.Millisecond, 5*time.Millisecond,
		"unparseable data and comments are dropped")
}

func TestRunSSE_NoCredentialsInLogs(t *testing.T) {
	logs := captureLogs(t)

	t.Run("http error status then connect", func(t *testing.T) {
		srv := newStreamServer(t, 2)
		connected, stop := runSSE(t, srv.URL+"/sse?key="+sseSecret, fastRetry, nil)
		select {
		case <-connected:
		case <-time.After(sseTestTimeout):
			t.Fatal("not connected")
		}
		stop()
	})
	t.Run("connection refused", func(t *testing.T) {
		// the first subtest already logged failures, so wait for one more than it left
		failures := func() int { return strings.Count(logs.String(), "sse: connection failed") }
		before := failures()
		_, stop := runSSE(t, "http://user:"+sseSecret+"@127.0.0.1:1/sse?key="+sseSecret, fastRetry, nil)
		require.Eventually(t, func() bool { return failures() > before }, sseTestTimeout, 5*time.Millisecond)
		stop()
	})
	t.Run("unparseable redirect", func(t *testing.T) {
		// net/http quotes an unparseable Location verbatim in its error
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Location", "https://sse.example.test/%zz?key="+sseSecret)
			w.WriteHeader(http.StatusFound)
		}))
		t.Cleanup(srv.Close)
		failures := func() int { return strings.Count(logs.String(), "sse: connection failed") }
		before := failures()
		_, stop := runSSE(t, srv.URL+"/sse", fastRetry, nil)
		require.Eventually(t, func() bool { return failures() > before }, sseTestTimeout, 5*time.Millisecond)
		stop()
	})

	out := logs.String()
	assert.NotContains(t, out, sseSecret, "no log line may carry a stream credential")
	assert.Contains(t, out, redactedQuery, "the masked query marker shows a query existed")
}
