package internal

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"sync/atomic"
	"time"

	"github.com/launchdarkly/eventsource"
)

const (
	// defaultSSEInitialRetry is the delay before the first retry. The library doubles it after each failure, up
	// to defaultSSEMaxRetry.
	defaultSSEInitialRetry = time.Second
	defaultSSEMaxRetry     = 30 * time.Second
	// sseJitterRatio randomizes retry delays, so many providers do not reconnect at the same moment after an outage.
	sseJitterRatio = 0.5
	// sseIdleTimeout is how long nothing at all may arrive before we treat the connection as dead and reconnect.
	sseIdleTimeout = 150 * time.Second
	// defaultSSEBackoffResetAfter is how long the stream must have been healthy before the retry delay starts over.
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
	// BackoffResetAfter is how long the stream must have been healthy before the delay starts over at InitialRetry.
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
// A connection that cannot be opened, or that drops, is retried by the library with growing delays and never
// given up, because the stream is usually only down temporarily. onConnected is called on every successful
// connection, onDisconnected whenever an established connection ends before ctx is cancelled. onMessage is
// called for every parsed message, whatever its type. None of them may block.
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
		var connected atomic.Bool
		markConnected := func() {
			if connected.Swap(true) {
				return
			}
			slog.Info("sse: connected", "url", MaskURL(rawURL))
			if onConnected != nil {
				onConnected()
			}
		}
		markDisconnected := func(err error) {
			if !connected.Swap(false) {
				slog.Warn("sse: connection failed; retrying", "url", MaskURL(rawURL), "error", describeError(err))
				return
			}
			slog.Warn("sse: disconnected; reconnecting", "url", MaskURL(rawURL), "error", describeError(err))
			if onDisconnected != nil {
				onDisconnected()
			}
		}
		stream, err := subscribe(ctx, rawURL, opts, markConnected, markDisconnected)
		if err != nil {
			return
		}
		consumeUntilDone(ctx, stream, onMessage)
		slog.Info("sse: closed", "url", MaskURL(rawURL))
	}()
	return done
}

// subscribe opens the stream and leaves retrying to the library, which keeps reconnecting until ctx is
// cancelled. The library reports no successful (re)connect, so a transport wrapper observes each accepted
// response instead; the error handler sees every failure, before or after connecting.
func subscribe(
	ctx context.Context, rawURL string, opts SSEOptions, onAccepted func(), onError func(error),
) (*eventsource.Stream, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	return eventsource.SubscribeWithRequestAndOptions(req,
		eventsource.StreamOptionHTTPClient(withNotifyingTransport(opts.Client, onAccepted)),
		eventsource.StreamOptionReadTimeout(sseIdleTimeout),
		eventsource.StreamOptionCanRetryFirstConnection(-1),
		eventsource.StreamOptionInitialRetry(opts.InitialRetry),
		eventsource.StreamOptionUseBackoff(opts.MaxRetry),
		eventsource.StreamOptionUseJitter(sseJitterRatio),
		eventsource.StreamOptionRetryResetInterval(opts.BackoffResetAfter),
		// the handler replaces the Errors channel, so nothing needs draining
		eventsource.StreamOptionErrorHandler(func(err error) eventsource.StreamErrorHandlerResult {
			onError(err)
			return eventsource.StreamErrorHandlerResult{}
		}),
	)
}

// withNotifyingTransport returns a copy of client whose transport calls onAccepted for every 200 response, the only
// status the library accepts as a connection.
func withNotifyingTransport(client *http.Client, onAccepted func()) *http.Client {
	hooked := *client
	base := hooked.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	hooked.Transport = notifyingTransport{base: base, onAccepted: onAccepted}
	return &hooked
}

// notifyingTransport is an http.RoundTripper that only observes responses; requests and responses pass through
// unchanged.
type notifyingTransport struct {
	base       http.RoundTripper
	onAccepted func()
}

func (t notifyingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if err == nil && resp.StatusCode == http.StatusOK {
		t.onAccepted()
	}
	return resp, err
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
		return fmt.Sprintf("%s %s: %s", urlErr.Op, MaskURL(urlErr.URL), describeTransportError(urlErr.Err))
	}
	return err.Error()
}

// describeTransportError keeps only network errors and timeouts verbatim; others, such as an unparseable redirect
// Location, can quote a URL with its credentials, so only their type is logged.
func describeTransportError(err error) string {
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return opErr.Error()
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return "timeout"
	}
	return fmt.Sprintf("%T", err)
}
