package dynatrace

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Dynatrace/openfeature-provider-go/internal"
	openfeature "github.com/open-feature/go-sdk/openfeature"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testFlagJSON = `{
  "flags": {
    "my-bool": {
      "state": "ENABLED",
      "variants": {"on": true, "off": false},
      "defaultVariant": "on"
    },
    "my-string": {
      "state": "ENABLED",
      "variants": {"hello": "world"},
      "defaultVariant": "hello"
    }
  }
}`

func newTestServer(body string, status int) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"test-etag"`)
		w.WriteHeader(status)
		if body != "" {
			fmt.Fprint(w, body)
		}
	}))
}

func newTestProvider(t *testing.T, srv *httptest.Server) *DynatraceProvider {
	t.Helper()
	p, err := NewProvider(validSDKKey,
		WithConfigOrigin(srv.URL),
		WithHTTPClient(srv.Client()),
		withPollInterval(500*time.Millisecond),
	)
	require.NoError(t, err)
	return p
}

func TestProvider_Metadata(t *testing.T) {
	p, err := NewProvider(validSDKKey)
	require.NoError(t, err)
	assert.Equal(t, "dynatrace", p.Metadata().Name)
}

func TestProvider_Init_Success(t *testing.T) {
	srv := newTestServer(testFlagJSON, 200)
	defer srv.Close()

	p := newTestProvider(t, srv)
	require.NoError(t, p.Init(openfeature.NewEvaluationContext("", nil)))
	defer p.Shutdown()

	// PROVIDER_READY is synthesized by the SDK after Init returns; the provider does not emit it on the channel (matching Java)
	assert.True(t, p.isReady())
}

func TestProvider_Init_Failure_Non2xx(t *testing.T) {
	srv := newTestServer("", 503)
	defer srv.Close()
	p := newTestProvider(t, srv)
	require.Error(t, p.Init(openfeature.NewEvaluationContext("", nil)))
	p.Shutdown()
}

func TestProvider_Init_Failure_EmptyBody(t *testing.T) {
	srv := newTestServer("", 200)
	defer srv.Close()
	p := newTestProvider(t, srv)
	require.Error(t, p.Init(openfeature.NewEvaluationContext("", nil)))
	p.Shutdown()
}

func TestProvider_BooleanEvaluation_BeforeInit(t *testing.T) {
	p, err := NewProvider(validSDKKey)
	require.NoError(t, err)
	result := p.BooleanEvaluation(context.Background(), "my-bool", false, nil)
	assert.False(t, result.Value)
	assert.NotEmpty(t, result.ResolutionError.Error())
}

func TestProvider_BooleanEvaluation_AfterInit(t *testing.T) {
	srv := newTestServer(testFlagJSON, 200)
	defer srv.Close()

	p := newTestProvider(t, srv)
	require.NoError(t, p.Init(openfeature.NewEvaluationContext("", nil)))
	defer p.Shutdown()

	assert.True(t, p.BooleanEvaluation(context.Background(), "my-bool", false, nil).Value)
}

// the CDN config carries an eventStreams block next to the flag definitions; flagd-core must still accept it
func TestProvider_Init_AcceptsEventStreamsInConfig(t *testing.T) {
	const body = `{
  "metadata": {"version": "1"},
  "flags": {
    "my-bool": {"state": "ENABLED", "variants": {"on": true, "off": false}, "defaultVariant": "on"}
  },
  "eventStreams": [{"type": "sse", "endpoint": {"requestUri": "/sse"}}]
}`
	srv := newTestServer(body, 200)
	defer srv.Close()

	p := newTestProvider(t, srv)
	require.NoError(t, p.Init(openfeature.NewEvaluationContext("", nil)))
	defer p.Shutdown()

	assert.True(t, p.BooleanEvaluation(context.Background(), "my-bool", false, nil).Value)
}

func TestProvider_BooleanEvaluation_DisabledFlag(t *testing.T) {
	const disabledJSON = `{
  "flags": {
    "my-bool": {
      "state": "DISABLED",
      "variants": {"on": true, "off": false},
      "defaultVariant": "on"
    }
  }
}`
	srv := newTestServer(disabledJSON, 200)
	defer srv.Close()

	p := newTestProvider(t, srv)
	require.NoError(t, p.Init(openfeature.NewEvaluationContext("", nil)))
	defer p.Shutdown()

	result := p.BooleanEvaluation(context.Background(), "my-bool", true, nil)
	assert.True(t, result.Value)
	assert.Equal(t, openfeature.DisabledReason, result.Reason)
	assert.Empty(t, result.Variant)
}

func TestProvider_BooleanEvaluation_NoDefaultVariant(t *testing.T) {
	const noDefaultJSON = `{
  "flags": {
    "my-bool": {
      "state": "ENABLED",
      "variants": {"on": true, "off": false}
    }
  }
}`
	srv := newTestServer(noDefaultJSON, 200)
	defer srv.Close()

	p := newTestProvider(t, srv)
	require.NoError(t, p.Init(openfeature.NewEvaluationContext("", nil)))
	defer p.Shutdown()

	result := p.BooleanEvaluation(context.Background(), "my-bool", true, nil)
	assert.True(t, result.Value)
	assert.Equal(t, openfeature.DefaultReason, result.Reason)
	assert.Empty(t, result.Variant)
}

func TestProvider_Shutdown_Idempotent(t *testing.T) {
	srv := newTestServer(testFlagJSON, 200)
	defer srv.Close()

	p := newTestProvider(t, srv)
	_ = p.Init(openfeature.NewEvaluationContext("", nil))
	go func() {
		for range p.EventChannel() {
		}
	}()
	p.Shutdown()
	p.Shutdown()
}

func TestProvider_StateTransition_StaleOnPollFailure(t *testing.T) {
	callCount := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount++
		if callCount == 1 {
			w.Header().Set("ETag", `"v1"`)
			w.WriteHeader(200)
			fmt.Fprint(w, testFlagJSON)
		} else {
			w.WriteHeader(503)
		}
	}))
	defer srv.Close()

	p := newTestProvider(t, srv)
	p.gracePeriod = 5 * time.Second
	require.NoError(t, p.Init(openfeature.NewEvaluationContext("", nil)))
	defer p.Shutdown()

	doneChan := make(chan struct{})
	var events []openfeature.EventType
	go func() {
		defer close(doneChan)
		for e := range p.EventChannel() {
			events = append(events, e.EventType)
			if e.EventType == openfeature.ProviderStale {
				return
			}
		}
	}()
	select {
	case <-doneChan:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for PROVIDER_STALE")
	}
	assert.Contains(t, events, openfeature.ProviderStale)
}

func TestProvider_GraceExpiry_TransitionsToError(t *testing.T) {
	callCount := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount++
		if callCount == 1 {
			w.Header().Set("ETag", `"v1"`)
			w.WriteHeader(200)
			fmt.Fprint(w, testFlagJSON)
		} else {
			w.WriteHeader(503)
		}
	}))
	defer srv.Close()

	p := newTestProvider(t, srv)
	p.gracePeriod = 50 * time.Millisecond
	require.NoError(t, p.Init(openfeature.NewEvaluationContext("", nil)))
	defer p.Shutdown()

	var seenError bool
	doneChan := make(chan struct{})
	go func() {
		defer close(doneChan)
		for e := range p.EventChannel() {
			if e.EventType == openfeature.ProviderError {
				seenError = true
				return
			}
		}
	}()
	select {
	case <-doneChan:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for PROVIDER_ERROR")
	}
	assert.True(t, seenError)
}

// TestProvider_ConfigChange_PopulatesFlagKeys verifies that PROVIDER_CONFIG_CHANGE
// events carry the actual changed flag keys (added, removed, or modified) rather
// than an empty slice. Workaround for flagd-core v0.15.4 not exposing
// setFlagsAndGetChangedKeys.
func TestProvider_ConfigChange_PopulatesFlagKeys(t *testing.T) {
	const initialJSON = `{
  "flags": {
    "my-bool":   {"state": "ENABLED", "variants": {"on": true, "off": false}, "defaultVariant": "on"},
    "my-string": {"state": "ENABLED", "variants": {"hello": "world"}, "defaultVariant": "hello"}
  }
}`
	// diff vs initial: my-bool modified (defaultVariant flipped), my-string removed, my-other added
	const updatedJSON = `{
  "flags": {
    "my-bool":  {"state": "ENABLED", "variants": {"on": true, "off": false}, "defaultVariant": "off"},
    "my-other": {"state": "ENABLED", "variants": {"a": 1, "b": 2}, "defaultVariant": "a"}
  }
}`

	callCount := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		callCount++
		if callCount == 1 {
			w.Header().Set("ETag", `"v1"`)
			w.WriteHeader(200)
			fmt.Fprint(w, initialJSON)
			return
		}
		w.Header().Set("ETag", `"v2"`)
		w.WriteHeader(200)
		fmt.Fprint(w, updatedJSON)
	}))
	defer srv.Close()

	p := newTestProvider(t, srv)
	require.NoError(t, p.Init(openfeature.NewEvaluationContext("", nil)))
	defer p.Shutdown()

	changeChan := make(chan openfeature.Event, 1)
	go func() {
		for e := range p.EventChannel() {
			if e.EventType == openfeature.ProviderConfigChange {
				select {
				case changeChan <- e:
				default:
				}
				return
			}
		}
	}()

	select {
	case e := <-changeChan:
		assert.ElementsMatch(t,
			[]string{"my-bool", "my-string", "my-other"},
			e.FlagChanges,
			"PROVIDER_CONFIG_CHANGE should report added/removed/modified keys",
		)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for PROVIDER_CONFIG_CHANGE")
	}
}

// TestProvider_ConfigChange_NoOpPoll_NoEvent verifies that a poll returning the
// same config does NOT fire PROVIDER_CONFIG_CHANGE. PollingManager filters out
// empty changed-key slices, so identical-config polls are silent.
func TestProvider_ConfigChange_NoOpPoll_NoEvent(t *testing.T) {
	// same body, different ETag each time so the client can't 304; forces storeFlags to run, which then diffs empty -> no event
	callCount := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		callCount++
		w.Header().Set("ETag", fmt.Sprintf(`"v%d"`, callCount))
		w.WriteHeader(200)
		fmt.Fprint(w, testFlagJSON)
	}))
	defer srv.Close()

	p := newTestProvider(t, srv)
	require.NoError(t, p.Init(openfeature.NewEvaluationContext("", nil)))
	defer p.Shutdown()

	gotChangeChan := make(chan openfeature.Event, 4)
	go func() {
		for e := range p.EventChannel() {
			if e.EventType == openfeature.ProviderConfigChange {
				gotChangeChan <- e
			}
		}
	}()

	// Wait long enough for at least 2 polls (poll interval = 500ms).
	select {
	case e := <-gotChangeChan:
		t.Fatalf("unexpected PROVIDER_CONFIG_CHANGE on no-op poll: keys=%v", e.FlagChanges)
	case <-time.After(1500 * time.Millisecond):
		// Expected: no event.
	}
}

// TestCommitFlags_ReturnsChangedKeys exercises the snapshot-diff logic in
// commitFlags directly: applying a config from scratch reports every flag as
// added, applying the same config a second time reports no changes, and
// applying a modified config reports only the affected keys.
func TestCommitFlags_ReturnsChangedKeys(t *testing.T) {
	const initialJSON = `{
  "flags": {
    "a": {"state": "ENABLED", "variants": {"on": true, "off": false}, "defaultVariant": "on"},
    "b": {"state": "ENABLED", "variants": {"hello": "world"}, "defaultVariant": "hello"}
  }
}`
	// a: defaultVariant flipped (modified); b: removed; c: added.
	const updatedJSON = `{
  "flags": {
    "a": {"state": "ENABLED", "variants": {"on": true, "off": false}, "defaultVariant": "off"},
    "c": {"state": "ENABLED", "variants": {"x": 1, "y": 2}, "defaultVariant": "x"}
  }
}`

	p, err := NewProvider(validSDKKey)
	require.NoError(t, err)

	keys, err := p.commitFlags(internal.FetchResult{Body: initialJSON})
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"a", "b"}, keys, "first commit reports all flags as added")

	keys, err = p.commitFlags(internal.FetchResult{Body: initialJSON})
	require.NoError(t, err)
	assert.Empty(t, keys, "re-applying the same config produces no changed keys")

	keys, err = p.commitFlags(internal.FetchResult{Body: updatedJSON})
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"a", "b", "c"}, keys, "modified+removed+added are all reported")
}

// An empty 2xx body must not leave validators behind. If it did, the next conditional poll could
// 304 and be read as success, moving a STALE provider back to READY over a config never applied.
// Here the server 304s only against the empty body's ETag ("v2"); staging never commits it, so the
// provider keeps sending the good init ETag ("v1"), keeps failing on the empty body, and degrades to
// ERROR instead of falsely recovering.
func TestProvider_EmptyBodyDoesNotFalselyRecover(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 { // init: good config
			w.Header().Set("ETag", `"v1"`)
			w.WriteHeader(200)
			fmt.Fprint(w, testFlagJSON)
			return
		}
		if r.Header.Get("If-None-Match") == `"v2"` { // would 304 only the empty body's validator
			w.WriteHeader(304)
			return
		}
		w.Header().Set("ETag", `"v2"`) // every poll serves an empty 200
		w.WriteHeader(200)
	}))
	defer srv.Close()

	p, err := NewProvider(validSDKKey,
		WithConfigOrigin(srv.URL),
		WithHTTPClient(srv.Client()),
		withPollInterval(100*time.Millisecond),
	)
	require.NoError(t, err)
	p.gracePeriod = time.Second
	require.NoError(t, p.Init(openfeature.NewEvaluationContext("", nil)))
	defer p.Shutdown()

	deadline := time.After(5 * time.Second)
	for {
		select {
		case e := <-p.EventChannel():
			switch e.EventType {
			case openfeature.ProviderReady:
				t.Fatal("empty body falsely recovered the provider to READY via a phantom 304")
			case openfeature.ProviderError:
				return // correct: stayed STALE and degraded to ERROR
			}
		case <-deadline:
			t.Fatal("provider never degraded to ERROR")
		}
	}
}

// TestCommitFlags_InvalidJSON_ReturnsError verifies commitFlags surfaces parse
// errors from the underlying evaluator rather than silently swallowing them.
func TestCommitFlags_InvalidJSON_ReturnsError(t *testing.T) {
	p, err := NewProvider(validSDKKey)
	require.NoError(t, err)

	_, err = p.commitFlags(internal.FetchResult{Body: `{"flags": "not-an-object"}`})
	require.Error(t, err)
}

// providers.md 2.1.1: poll ticks skipped because a fetch is in flight must not reset the
// staleness grace timer, so a STALE provider still degrades to ERROR when the grace period
// expires during a long-running fetch.
func TestProvider_SkippedTicks_DoNotResetGraceTimer(t *testing.T) {
	var calls atomic.Int32
	blockChan := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch n := calls.Add(1); {
		case n == 1: // initial fetch
			w.Header().Set("ETag", `"v1"`)
			w.WriteHeader(200)
			fmt.Fprint(w, testFlagJSON)
		case n <= 3: // first poll: both attempts fail, arming the grace timer
			w.WriteHeader(503)
		default: // second poll: holds the single-flight slot, so later ticks are skipped
			select {
			case <-blockChan:
			case <-r.Context().Done():
			}
		}
	}))
	// Teardown runs LIFO: unblock the stalled handler before srv.Close waits on it.
	defer srv.Close()
	defer close(blockChan)

	p, err := NewProvider(validSDKKey,
		WithConfigOrigin(srv.URL),
		WithHTTPClient(srv.Client()),
		withPollInterval(100*time.Millisecond),
	)
	require.NoError(t, err)
	p.gracePeriod = time.Second
	require.NoError(t, p.Init(openfeature.NewEvaluationContext("", nil)))
	defer p.Shutdown()

	deadline := time.After(5 * time.Second)
	for {
		select {
		case e := <-p.EventChannel():
			if e.EventType == openfeature.ProviderError {
				assert.Greater(t, calls.Load(), int32(3), "a poll must have been in flight")
				assert.Less(t, calls.Load(), int32(10),
					"ticks contending with the in-flight fetch must not reach the CDN")
				return
			}
		case <-deadline:
			t.Fatal("grace period did not expire: skipped ticks appear to have reset it")
		}
	}
}

// initFailureThenRecoveryServer fails every request until flip is closed, then serves config.
func initFailureThenRecoveryServer(status int, flipChan <-chan struct{}, calls *atomic.Int32) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		select {
		case <-flipChan:
			w.Header().Set("ETag", `"v1"`)
			w.WriteHeader(200)
			fmt.Fprint(w, testFlagJSON)
		default:
			w.WriteHeader(status)
		}
	}))
}

// providers.md 2.4: a failed initial fetch is not terminal. The polling timer still runs, so
// the provider recovers without operator action once the CDN comes back.
func TestProvider_Init_Failure_RecoversOnPollingTimer(t *testing.T) {
	var calls atomic.Int32
	flipChan := make(chan struct{})
	srv := initFailureThenRecoveryServer(503, flipChan, &calls)
	defer srv.Close()

	p := newTestProvider(t, srv)
	require.Error(t, p.Init(openfeature.NewEvaluationContext("", nil)), "init must surface the failure")
	defer p.Shutdown()
	assert.False(t, p.isReady(), "no config means evaluations report PROVIDER_NOT_READY")

	close(flipChan) // CDN recovers

	deadline := time.After(5 * time.Second)
	for {
		select {
		case e := <-p.EventChannel():
			if e.EventType == openfeature.ProviderReady {
				assert.True(t, p.isReady())
				assert.True(t, p.BooleanEvaluation(context.Background(), "my-bool", false, nil).Value,
					"recovered provider serves the fetched config")
				return
			}
		case <-deadline:
			t.Fatal("provider never recovered: polling did not start after a failed init")
		}
	}
}

// providers.md 4: auth errors are never fatal, on initialization included.
func TestProvider_Init_Failure_401_IsNotFatal(t *testing.T) {
	var calls atomic.Int32
	flipChan := make(chan struct{})
	srv := initFailureThenRecoveryServer(401, flipChan, &calls)
	defer srv.Close()

	p := newTestProvider(t, srv)
	err := p.Init(openfeature.NewEvaluationContext("", nil))
	require.Error(t, err)
	defer p.Shutdown()

	// The SDK only reports FATAL for a ProviderInitError carrying ProviderFatalCode.
	var initErr *openfeature.ProviderInitError
	assert.False(t, errors.As(err, &initErr), "a 401 must not produce a fatal init error")

	before := calls.Load()
	assert.Eventually(t, func() bool { return calls.Load() > before }, 3*time.Second, 50*time.Millisecond,
		"provider must keep retrying after a 401 on init")

	close(flipChan)
	assert.Eventually(t, p.isReady, 5*time.Second, 50*time.Millisecond,
		"provider must recover once the auth failure clears")
}

// A body that arrives 200 but cannot be applied must not leave its validators cached: the next
// poll would then revalidate to 304, and a 304 is reported as a success, which would bring the
// provider up READY with no flags loaded.
func TestProvider_RejectedConfig_DoesNotCacheValidators(t *testing.T) {
	var serveValid atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("If-None-Match") != "" || r.Header.Get("If-Modified-Since") != "" {
			// The provider never applied the first body, so it must not ask us to revalidate it.
			w.WriteHeader(304)
			return
		}
		w.Header().Set("ETag", `"v1"`)
		w.Header().Set("Last-Modified", "Thu, 01 Jan 2026 00:00:00 GMT")
		w.WriteHeader(200)
		if serveValid.Load() {
			fmt.Fprint(w, testFlagJSON)
			return
		}
		fmt.Fprint(w, `{"flags": "not-an-object"}`)
	}))
	defer srv.Close()

	p := newTestProvider(t, srv)
	require.Error(t, p.Init(openfeature.NewEvaluationContext("", nil)), "an unusable config fails init")
	defer p.Shutdown()

	serveValid.Store(true)
	assert.Eventually(t, p.isReady, 5*time.Second, 50*time.Millisecond,
		"provider must refetch unconditionally and recover on the valid config")
	assert.True(t, p.BooleanEvaluation(context.Background(), "my-bool", false, nil).Value)
}

// a deferred re-fetch can race the commit of the fetch before it, so a 200 older than the applied config must not apply
func TestProvider_OlderConfigIsNotApplied(t *testing.T) {
	applied := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Last-Modified", applied.Format(http.TimeFormat))
		fmt.Fprint(w, testFlagJSON)
	}))
	defer srv.Close()
	p, err := NewProvider(validSDKKey, WithConfigOrigin(srv.URL), WithHTTPClient(srv.Client()), withPollInterval(time.Hour))
	require.NoError(t, err)
	require.NoError(t, p.Init(openfeature.NewEvaluationContext("", nil)))
	defer p.Shutdown()

	offJSON := strings.Replace(testFlagJSON, `"defaultVariant": "on"`, `"defaultVariant": "off"`, 1)
	myBool := func() bool { return p.BooleanEvaluation(context.Background(), "my-bool", true, nil).Value }
	result := func(at time.Time) internal.FetchResult {
		return internal.FetchResult{Status: http.StatusOK, Body: offJSON, LastModified: at.Format(http.TimeFormat)}
	}

	p.successChan <- result(applied.Add(-time.Hour))
	assert.Never(t, func() bool { return !myBool() }, 200*time.Millisecond, 10*time.Millisecond,
		"an older config must not replace the applied one")
	p.successChan <- result(applied.Add(time.Hour))
	assert.Eventually(t, func() bool { return !myBool() }, time.Second, 10*time.Millisecond, "a newer config applies")
}
