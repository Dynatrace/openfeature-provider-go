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

// runSSE starts RunSSE and stops it on cleanup; connected receives one value per onConnected call.
// onMessage may be nil.
func runSSE(
	t *testing.T, rawURL string, opts SSEOptions, onMessage func(SSEMessage),
) (connected <-chan struct{}, stop func()) {
	t.Helper()
	ch := make(chan struct{}, 8)
	ctx, cancel := context.WithCancel(context.Background())
	done := RunSSE(ctx, rawURL, opts, func() { ch <- struct{}{} }, onMessage)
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
	return ch, stop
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
		_, stop := runSSE(t, "http://user:"+sseSecret+"@127.0.0.1:1/sse?key="+sseSecret, fastRetry, nil)
		require.Eventually(t, func() bool { return strings.Contains(logs.String(), "sse: connection failed") },
			sseTestTimeout, 5*time.Millisecond)
		stop()
	})

	out := logs.String()
	assert.NotContains(t, out, sseSecret, "no log line may carry a stream credential")
	assert.Contains(t, out, redactedQuery, "the masked query marker shows a query existed")
}
