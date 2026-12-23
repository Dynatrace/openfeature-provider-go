// Package dynatrace provides a Dynatrace OpenFeature provider for Go server-side applications.
// It wraps flagd-core for in-process flag evaluation and fetches configuration from the
// Dynatrace CDN with ETag revalidation, polling, retry, and state management.
package dynatrace

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Dynatrace/openfeature-provider-go/internal"
	"github.com/open-feature/flagd/core/pkg/evaluator"
	"github.com/open-feature/flagd/core/pkg/logger"
	"github.com/open-feature/flagd/core/pkg/model"
	"github.com/open-feature/flagd/core/pkg/notifications"
	"github.com/open-feature/flagd/core/pkg/store"
	flagdsync "github.com/open-feature/flagd/core/pkg/sync"
	openfeature "github.com/open-feature/go-sdk/openfeature"
	"go.uber.org/zap"
)

const (
	providerName       = "dynatrace"
	defaultGracePeriod = 60 * time.Second
	channelBufferSize  = 8
	// versionMetadataKey is the flag-set metadata key carrying the config version.
	versionMetadataKey = "version"
	// modulePath is this module's import path, used to resolve the SDK version at runtime.
	modulePath = "github.com/Dynatrace/openfeature-provider-go"
	// fallbackSDKVersion is reported when the module version is unavailable; it must be valid semver.
	fallbackSDKVersion = "0.0.0"
)

var (
	_ openfeature.FeatureProvider = (*DynatraceProvider)(nil)
	_ openfeature.StateHandler    = (*DynatraceProvider)(nil)
	_ openfeature.EventHandler    = (*DynatraceProvider)(nil)
)

// DynatraceProvider is a Dynatrace OpenFeature provider for server-side Go applications.
// Use NewProvider to construct one, then register via openfeature.SetProvider.
type DynatraceProvider struct {
	config       providerConfig
	evaluator    evaluator.IEvaluator
	flagStore    *store.Store
	fetcher      *internal.CDNFetcher
	httpClient   *http.Client
	configOrigin string
	eventsChan   chan openfeature.Event
	pollInterval time.Duration
	gracePeriod  time.Duration
	lookupEnv    func(string) (string, bool)
	// sseConnectedPollInterval is the poll cadence while the SSE stream is connected and the last fetch
	// succeeded; pollInterval applies otherwise
	sseConnectedPollInterval time.Duration

	state             atomic.Pointer[openfeature.State]
	successChan       chan internal.FetchResult
	failureChan       chan string
	poller            *internal.Poller
	pollCancel        context.CancelFunc
	pollDoneChan      <-chan struct{}
	sseDisabled       bool
	sseMu             sync.Mutex // guards the stream fields and the poll cadence they select
	sse               *sseStream
	sseConnected      bool
	currentInterval   time.Duration
	sseRetry          internal.SSEOptions
	sseStopped        bool
	sseUnusableLogged bool
	stateLoopDoneChan chan struct{}
	shutdownOnce      sync.Once

	metricsAggregator    *internal.MetricsAggregator
	metricsFlusher       *internal.MetricsFlusher
	metricsHook          openfeature.Hook
	metricsOrigin        string
	metricsFlushInterval time.Duration
	metricsCancel        context.CancelFunc
	metricsDoneChan      <-chan struct{}
}

// ProviderOption configures a DynatraceProvider.
type ProviderOption func(*DynatraceProvider)

// WithConfigOrigin overrides the config origin (scheme, host, and port). For dev/labs environments.
// The platform and key path segments are appended automatically.
// Production URL is derived automatically from the SDK key.
// If set, carefully consider whether WithMetricsOrigin should be set too; an SDK proxy or
// custom host typically serves both.
func WithConfigOrigin(origin string) ProviderOption {
	return func(p *DynatraceProvider) { p.configOrigin = origin }
}

// WithHTTPClient injects a custom HTTP client (e.g. a test server client).
func WithHTTPClient(c *http.Client) ProviderOption {
	return func(p *DynatraceProvider) { p.httpClient = c }
}

// withPollInterval overrides the polling interval. Not user-configurable per spec; exposed for testing.
func withPollInterval(d time.Duration) ProviderOption {
	return func(p *DynatraceProvider) { p.pollInterval = d }
}

// WithSSEDisabled stops the provider from opening the SSE stream. Without it, the provider opens the stream
// the config advertises, if any.
func WithSSEDisabled() ProviderOption {
	return func(p *DynatraceProvider) { p.sseDisabled = true }
}

// withLookupEnv overrides the env lookup. Exposed for testing.
func withLookupEnv(fn func(string) (string, bool)) ProviderOption {
	return func(p *DynatraceProvider) { p.lookupEnv = fn }
}

// withSSERetry overrides the SSE reconnect delays. Exposed for testing.
func withSSERetry(initial, maxDelay time.Duration) ProviderOption {
	return func(p *DynatraceProvider) {
		p.sseRetry = internal.SSEOptions{InitialRetry: initial, MaxRetry: maxDelay}
	}
}

// withSSEConnectedPollInterval overrides the poll cadence used while the SSE stream is connected and the latest
// fetch succeeded (default 10 minutes). Not user-configurable per spec; exposed for testing.
func withSSEConnectedPollInterval(d time.Duration) ProviderOption {
	return func(p *DynatraceProvider) { p.sseConnectedPollInterval = d }
}

// withGracePeriod overrides how long the provider stays STALE after a failed fetch before it goes to ERROR
// (default 1 minute). Not user-configurable per spec; exposed for testing.
func withGracePeriod(d time.Duration) ProviderOption {
	return func(p *DynatraceProvider) { p.gracePeriod = d }
}

// the e2e suite is a separate package, so it cannot use the unexported options above; it reaches them through
// internal, which code outside this repository cannot import
func init() {
	internal.SpecTimingsOption = func(t internal.SpecTimings) any {
		return ProviderOption(func(p *DynatraceProvider) {
			if t.GracePeriod > 0 {
				withGracePeriod(t.GracePeriod)(p)
			}
			if t.SSEConnectedPollInterval > 0 {
				withSSEConnectedPollInterval(t.SSEConnectedPollInterval)(p)
			}
		})
	}
}

// WithEvaluator injects a custom flagd-core evaluator. Exposed for testing.
func WithEvaluator(e evaluator.IEvaluator) ProviderOption {
	return func(p *DynatraceProvider) { p.evaluator = e }
}

// WithMetricsOrigin overrides the metrics origin (scheme, host, and optional port). For
// dev/labs environments. The provider appends /v1/metrics. Production URL is derived
// automatically from the SDK key.
func WithMetricsOrigin(origin string) ProviderOption {
	return func(p *DynatraceProvider) { p.metricsOrigin = origin }
}

// WithMetricsFlushInterval overrides the periodic metrics flush cadence (default 30s).
func WithMetricsFlushInterval(d time.Duration) ProviderOption {
	return func(p *DynatraceProvider) { p.metricsFlushInterval = d }
}

// NewProvider creates a DynatraceProvider for the given SDK key.
// An empty sdkKey falls back to the DT_FM_SDK_KEY env var. Options left unset fall back to their
// env vars (DT_FM_CONFIG_ORIGIN, DT_FM_METRICS_ORIGIN, DT_FM_SSE_DISABLED), read once here.
// The key is validated immediately; an error is returned if it is missing or its format is invalid.
func NewProvider(sdkKey string, opts ...ProviderOption) (*DynatraceProvider, error) {
	zapLog := zap.NewNop()
	log := logger.NewLogger(zapLog, false)
	flagStore, _ := store.NewStore(log, nil)
	eval := evaluator.NewJSON(log, flagStore)

	p := &DynatraceProvider{
		evaluator:                eval,
		flagStore:                flagStore,
		eventsChan:               make(chan openfeature.Event, channelBufferSize),
		pollInterval:             internal.DefaultPollInterval,
		gracePeriod:              defaultGracePeriod,
		sseConnectedPollInterval: internal.DefaultSSEConnectedPollInterval,
		successChan:              make(chan internal.FetchResult, channelBufferSize),
		failureChan:              make(chan string, channelBufferSize),
		lookupEnv:                os.LookupEnv,
	}
	p.setState(openfeature.NotReadyState)
	for _, opt := range opts {
		opt(p)
	}

	cfg, err := resolveConfig(sdkKey, p.configOrigin, p.metricsOrigin, p.lookupEnv)
	if err != nil {
		return nil, err
	}
	p.sseDisabled = resolveSSEDisabled(p.sseDisabled, p.lookupEnv)
	// a fetch must never outlive its poll interval (providers.md 2.1); only checked with the default client, since a custom one owns its timeout
	if p.httpClient == nil && p.pollInterval <= internal.MaxFetchDuration() {
		return nil, fmt.Errorf(
			"pollInterval (%s) must be greater than the worst-case fetch duration (%s)",
			p.pollInterval, internal.MaxFetchDuration(),
		)
	}
	p.config = cfg
	p.fetcher = internal.NewCDNFetcher(cfg.cdnURL, p.httpClient)

	p.metricsAggregator = internal.NewMetricsAggregator(internal.DefaultMetricsHardCap)
	p.metricsFlusher = internal.NewMetricsFlusher(
		p.metricsAggregator,
		p.httpClient,
		cfg.sdkKey,
		cfg.metricsURL,
		p.metricsFlushInterval,
		internal.DefaultMetricsSoftCap,
		resolveSDKVersion(),
		providerName,
	)
	p.metricsHook = internal.NewMetricsHook(p.metricsAggregator, time.Now, p.metricsFlusher.RecordChan())
	return p, nil
}

// Metadata returns provider metadata.
func (p *DynatraceProvider) Metadata() openfeature.Metadata {
	return openfeature.Metadata{Name: providerName}
}

// Hooks returns the provider hooks. The metrics hook records every evaluation for aggregation.
func (p *DynatraceProvider) Hooks() []openfeature.Hook {
	if p.metricsHook == nil {
		return nil
	}
	return []openfeature.Hook{p.metricsHook}
}

// Init fetches the initial flag configuration and starts polling.
//
// A failed initial fetch is not terminal. The polling timer, state loop and metrics flusher
// start either way, so the provider recovers on a later tick exactly like any other fetch
// failure (providers.md 2.4). Init still returns the error, which the SDK reports as a plain
// ERROR; auth failures are no exception, since 401/403 are recoverable once a key is rotated
// or a backend fault clears (providers.md 4). A malformed key never reaches this point: it is
// rejected in NewProvider, before any network activity.
func (p *DynatraceProvider) Init(_ openfeature.EvaluationContext) error {
	slog.Info("initializing dynatrace provider", "key", p.config.publicKey())
	if p.sseDisabled {
		slog.Debug("sse disabled by configuration; polling only")
	}

	body, initErr := p.loadInitialConfig()
	if initErr != nil {
		// nothing to undo: ETag/Last-Modified are stored only after a body applies, and this one did not
		slog.Error("initial cdn fetch failed; starting in ERROR and recovering on the polling timer",
			"key", p.config.publicKey(), "error", initErr)
	} else {
		p.setState(openfeature.ReadyState)
	}

	p.startBackgroundLoops()

	if initErr != nil {
		return initErr
	}
	p.syncSSE(body)
	slog.Info("dynatrace provider initialized", "key", p.config.publicKey())
	return nil
}

// loadInitialConfig fetches and applies the initial config, and returns the applied body.
func (p *DynatraceProvider) loadInitialConfig() (string, error) {
	result, fetchErr := p.fetcher.Fetch(context.Background())
	if fetchErr != nil {
		return "", fmt.Errorf("initial cdn fetch failed: %w", fetchErr)
	}
	if result.IsSkipped() {
		return "", fmt.Errorf("initial cdn fetch was skipped")
	}
	if !result.IsSuccess() {
		return "", fmt.Errorf("initial cdn fetch returned HTTP %d", result.Status)
	}
	if result.Body == "" {
		return "", fmt.Errorf("initial cdn response body was empty")
	}
	if setErr := p.evaluator.SetState(flagdsync.DataSync{
		FlagData: result.Body,
		Source:   p.config.cdnURL,
	}); setErr != nil {
		return "", fmt.Errorf("initial cdn config is invalid: %w", setErr)
	}
	// applied: remember this response's ETag/Last-Modified so the first poll is conditional
	p.fetcher.Commit(result.ETag, result.LastModified)
	p.updateMetricsVersionFromFlagSet(result.Body)
	return result.Body, nil
}

// sseStream is one opened SSE stream. Its callbacks act only while it is the provider's current stream, so a
// replaced or closed stream cannot change the cadence or trigger a fetch.
type sseStream struct {
	url  string
	stop func()
}

// syncSSE makes the open stream match the one the config advertises. It is called after every applied config,
// so a provider whose initial fetch failed still opens the stream after its first successful poll, a moved
// stream is reopened at its new URL, and a withdrawn one is closed. It does nothing if SSE is disabled or the
// provider has shut down.
func (p *DynatraceProvider) syncSSE(body string) {
	if p.sseDisabled {
		return
	}
	old := p.swapSSE(body)
	if old != nil {
		// outside sseMu: the stream's callbacks take it, so waiting for the stream under it would deadlock
		old.stop()
	}
}

// swapSSE opens or closes the current stream as the config requires and returns the stream to stop, if any.
func (p *DynatraceProvider) swapSSE(body string) *sseStream {
	p.sseMu.Lock()
	defer p.sseMu.Unlock()
	if p.sseStopped {
		return nil
	}
	sseURL, advertised := internal.ParseSSEURL(body, internal.OriginOf(p.config.cdnURL))
	// the URL is not logged unmasked because it can carry credentials
	if sseURL == "" && advertised && !p.sseUnusableLogged {
		p.sseUnusableLogged = true
		slog.Warn("advertised sse stream is unusable; using polling only")
	}
	old := p.sse
	switch {
	case old != nil && old.url == sseURL:
		return nil
	case old == nil && sseURL == "":
		return nil
	case sseURL == "":
		slog.Info("config no longer advertises an sse stream; using polling only")
		p.sse = nil
	case old != nil:
		slog.Info("sse stream url rotated; reconnecting", "url", internal.MaskURL(sseURL))
		p.sse = p.openSSE(sseURL)
	default:
		slog.Info("opening sse stream", "url", internal.MaskURL(sseURL))
		p.sse = p.openSSE(sseURL)
	}
	if old != nil {
		p.setSSEConnectedLocked(false)
	}
	return old
}

// openSSE starts a stream whose callbacks are bound to it.
func (p *DynatraceProvider) openSSE(sseURL string) *sseStream {
	s := &sseStream{url: sseURL}
	ctx, cancel := context.WithCancel(context.Background())
	opts := p.sseRetry
	opts.Client = p.sseHTTPClient()
	done := internal.RunSSE(ctx, sseURL, opts,
		func() { p.onSSEConnected(s) },
		func() { p.onSSEDisconnected(s) },
		func(msg internal.SSEMessage) { p.onSSEMessage(s, msg) })
	s.stop = func() {
		cancel()
		<-done
	}
	return s
}

// lockIfCurrent takes sseMu and reports whether s is still the current stream; the caller must unlock.
func (p *DynatraceProvider) lockIfCurrent(s *sseStream) bool {
	p.sseMu.Lock()
	return p.sse == s
}

// onSSEMessage fetches on a refetchConfig message; the message itself carries no flags.
func (p *DynatraceProvider) onSSEMessage(s *sseStream, msg internal.SSEMessage) {
	defer p.sseMu.Unlock()
	if !p.lockIfCurrent(s) {
		return
	}
	if msg.Type != internal.SSETypeRefetchConfig {
		slog.Debug("ignoring sse message", "type", msg.Type)
		return
	}
	slog.Debug("sse refetchConfig received; triggering cdn re-fetch", "last_modified", msg.LastModified,
		"known", msg.HasLastModified)
	p.poller.RequestOutOfBandFetch(msg.LastModified, msg.HasLastModified)
}

// onSSEConnected runs on every (re)connect: a change may have been announced while the stream was down, so
// it fetches once now. The cadence is not changed here; it relaxes once a fetch succeeds.
func (p *DynatraceProvider) onSSEConnected(s *sseStream) {
	defer p.sseMu.Unlock()
	if !p.lockIfCurrent(s) {
		return
	}
	slog.Info("sse connected; fetching to catch up")
	p.setSSEConnectedLocked(true)
	p.poller.RequestOutOfBandFetch(0, false)
}

// onSSEDisconnected switches to the fast cadence; the stream reconnects on its own. The provider state is
// not touched: it follows fetch outcomes only.
func (p *DynatraceProvider) onSSEDisconnected(s *sseStream) {
	defer p.sseMu.Unlock()
	if !p.lockIfCurrent(s) {
		return
	}
	if p.setSSEConnectedLocked(false) {
		slog.Warn("sse disconnected; polling at the fast cadence until it reconnects", "interval", p.pollInterval)
	}
}

// setSSEConnectedLocked records whether the stream is connected and reports whether that changed. Losing the
// stream switches to the fast cadence at once; a new connection waits for a successful fetch to relax it.
// Callers must hold sseMu.
func (p *DynatraceProvider) setSSEConnectedLocked(connected bool) bool {
	if p.sseConnected == connected {
		return false
	}
	p.sseConnected = connected
	if !connected {
		p.setPollIntervalLocked(p.pollInterval)
	}
	return true
}

// onFetchOutcome picks the cadence after a fetch: relaxed only if it succeeded while SSE is connected.
func (p *DynatraceProvider) onFetchOutcome(ok bool) {
	p.sseMu.Lock()
	defer p.sseMu.Unlock()
	want := p.pollInterval
	if ok && p.sseConnected {
		want = p.sseConnectedPollInterval
	}
	p.setPollIntervalLocked(want)
}

// setPollIntervalLocked switches the poller to want unless it already runs at it. Callers must hold sseMu.
func (p *DynatraceProvider) setPollIntervalLocked(want time.Duration) {
	if want == p.currentInterval {
		return
	}
	p.currentInterval = want
	slog.Info("changing poll interval", "interval", want, "sse_connected", p.sseConnected)
	p.poller.SetInterval(want)
}

// sseHTTPClient returns the injected HTTP client without its timeout, which would cut the long-lived stream.
// Nil means RunSSE uses its default client.
func (p *DynatraceProvider) sseHTTPClient() *http.Client {
	if p.httpClient == nil {
		return nil
	}
	client := *p.httpClient
	client.Timeout = 0
	return &client
}

// stopSSE closes the stream, waits for it to finish, and prevents any later start.
func (p *DynatraceProvider) stopSSE() {
	p.sseMu.Lock()
	p.sseStopped = true
	s := p.sse
	p.sse = nil
	p.sseMu.Unlock()
	if s != nil {
		s.stop()
	}
}

// startBackgroundLoops starts the state loop, the polling timer and the metrics flusher. The
// polling timer starts only once the initial fetch has settled, so it never contends with it
// (providers.md 3.1).
func (p *DynatraceProvider) startBackgroundLoops() {
	p.currentInterval = p.pollInterval
	p.stateLoopDoneChan = make(chan struct{})
	go p.stateLoop()

	pollCtx, pollCancel := context.WithCancel(context.Background())
	p.pollCancel = pollCancel
	p.poller = internal.NewPoller(p.fetcher.TryFetch, p.fetcher.IsNewerThanCommitted, p.successChan, p.failureChan,
		p.pollInterval)
	p.pollDoneChan = p.poller.Start(pollCtx)

	metricsCtx, metricsCancel := context.WithCancel(context.Background())
	p.metricsCancel = metricsCancel
	p.metricsDoneChan = p.metricsFlusher.Run(metricsCtx)
}

// Shutdown stops polling and transitions to NOT_READY. Idempotent.
func (p *DynatraceProvider) Shutdown() {
	p.shutdownOnce.Do(func() {
		slog.Info("shutting down dynatrace provider")
		// the stream is closed first, because that also blocks any later start, so a poll that succeeds during shutdown cannot open one
		p.stopSSE()
		if p.pollCancel != nil {
			p.pollCancel()
			<-p.pollDoneChan
			<-p.stateLoopDoneChan
		}
		if p.metricsCancel != nil {
			p.metricsCancel()
			<-p.metricsDoneChan
		}
		p.setState(openfeature.NotReadyState)
		slog.Info("dynatrace provider shut down")
	})
}

// EventChannel returns the channel on which the provider emits lifecycle events.
func (p *DynatraceProvider) EventChannel() <-chan openfeature.Event { return p.eventsChan }

// BooleanEvaluation resolves a boolean flag.
func (p *DynatraceProvider) BooleanEvaluation(ctx context.Context, flag string, defaultValue bool, flatCtx openfeature.FlattenedContext) openfeature.BoolResolutionDetail {
	value, detail := resolve(p, ctx, flag, defaultValue, flatCtx, p.evaluator.ResolveBooleanValue, identity[bool])
	return openfeature.BoolResolutionDetail{Value: value, ProviderResolutionDetail: detail}
}

// StringEvaluation resolves a string flag.
func (p *DynatraceProvider) StringEvaluation(ctx context.Context, flag string, defaultValue string, flatCtx openfeature.FlattenedContext) openfeature.StringResolutionDetail {
	value, detail := resolve(p, ctx, flag, defaultValue, flatCtx, p.evaluator.ResolveStringValue, identity[string])
	return openfeature.StringResolutionDetail{Value: value, ProviderResolutionDetail: detail}
}

// FloatEvaluation resolves a float64 flag.
func (p *DynatraceProvider) FloatEvaluation(ctx context.Context, flag string, defaultValue float64, flatCtx openfeature.FlattenedContext) openfeature.FloatResolutionDetail {
	value, detail := resolve(p, ctx, flag, defaultValue, flatCtx, p.evaluator.ResolveFloatValue, identity[float64])
	return openfeature.FloatResolutionDetail{Value: value, ProviderResolutionDetail: detail}
}

// IntEvaluation resolves an int64 flag.
func (p *DynatraceProvider) IntEvaluation(ctx context.Context, flag string, defaultValue int64, flatCtx openfeature.FlattenedContext) openfeature.IntResolutionDetail {
	value, detail := resolve(p, ctx, flag, defaultValue, flatCtx, p.evaluator.ResolveIntValue, identity[int64])
	return openfeature.IntResolutionDetail{Value: value, ProviderResolutionDetail: detail}
}

// ObjectEvaluation resolves an object flag.
func (p *DynatraceProvider) ObjectEvaluation(ctx context.Context, flag string, defaultValue any, flatCtx openfeature.FlattenedContext) openfeature.InterfaceResolutionDetail {
	value, detail := resolve(p, ctx, flag, defaultValue, flatCtx, p.evaluator.ResolveObjectValue, func(m map[string]any) any { return m })
	return openfeature.InterfaceResolutionDetail{Value: value, ProviderResolutionDetail: detail}
}

func identity[T any](v T) T { return v }

func resolve[T, U any](
	p *DynatraceProvider,
	ctx context.Context, flag string, defaultValue U, flatCtx openfeature.FlattenedContext,
	fn func(context.Context, string, string, map[string]any) (T, string, string, model.Metadata, error),
	convert func(T) U,
) (U, openfeature.ProviderResolutionDetail) {
	if !p.isReady() {
		return defaultValue, notReadyDetail()
	}
	value, variant, reason, metadata, err := fn(ctx, "", flag, flatCtx)
	if err != nil {
		return defaultValue, mapError(flag, err)
	}
	// Disabled flags succeed with no value; use the caller's code default.
	if reason == model.DisabledReason {
		return defaultValue, openfeature.ProviderResolutionDetail{
			Reason:       openfeature.Reason(model.DisabledReason),
			FlagMetadata: openfeature.FlagMetadata(metadata),
		}
	}
	if reason == model.FallbackReason {
		return defaultValue, openfeature.ProviderResolutionDetail{
			Reason:       openfeature.DefaultReason,
			FlagMetadata: openfeature.FlagMetadata(metadata),
		}
	}
	return convert(value), openfeature.ProviderResolutionDetail{
		Variant:      variant,
		Reason:       openfeature.Reason(reason),
		FlagMetadata: openfeature.FlagMetadata(metadata),
	}
}

// commitFlags applies a fetched config payload and returns the changed keys. Before applying the
// new config it seals the current metrics batch under the old version and flushes it, so
// pre-rotation counts are reported against the version under which they occurred; the live
// version is then bumped on the now-empty aggregator.
func (p *DynatraceProvider) commitFlags(result internal.FetchResult) ([]string, error) {
	p.metricsFlusher.EnqueueSealedBatch(p.metricsAggregator.Drain())

	before := flagsByKey(p.flagStore)
	if err := p.evaluator.SetState(flagdsync.DataSync{FlagData: result.Body, Source: p.config.cdnURL}); err != nil {
		// not applied, so its ETag/Last-Modified are not stored; the next poll refetches instead of 304-ing
		return nil, err
	}
	// applied: remember this body's ETag/Last-Modified so the next poll can revalidate to 304
	p.fetcher.Commit(result.ETag, result.LastModified)
	after := flagsByKey(p.flagStore)

	p.updateMetricsVersionFromFlagSet(result.Body)

	changed := notifications.NewFromFlags(before, after)
	if len(changed) == 0 {
		return nil, nil
	}
	keys := make([]string, 0, len(changed))
	for k := range changed {
		keys = append(keys, k)
	}
	return keys, nil
}

// isNewerThanApplied reports whether result's Last-Modified is newer than the applied config's; a result
// without a parseable one counts as newer.
func (p *DynatraceProvider) isNewerThanApplied(result internal.FetchResult) bool {
	t, ok := internal.ParseHTTPDate(result.LastModified)
	return !ok || p.fetcher.IsNewerThanCommitted(t.Unix())
}

// flagsByKey returns the store's flags keyed by flag key, or nil on read failure.
func flagsByKey(s *store.Store) map[string]model.Flag {
	if s == nil {
		return nil
	}
	flags, _, err := s.GetAll(context.Background(), nil)
	if err != nil {
		return nil
	}
	out := make(map[string]model.Flag, len(flags))
	for _, f := range flags {
		out[f.Key] = f
	}
	return out
}

// updateMetricsVersionFromFlagSet reads the flag-set (config) version from an applied payload and sets it on
// the aggregator. Blank, absent, or non-string versions are ignored.
//
// The set metadata is read from the payload itself: flagd-core merges it into each flag's metadata,
// where a flag-level "version" overrides it, so a stored flag does not reliably carry the set version.
func (p *DynatraceProvider) updateMetricsVersionFromFlagSet(body string) {
	var payload struct {
		Metadata map[string]any `json:"metadata"`
	}
	if err := json.Unmarshal([]byte(body), &payload); err != nil {
		slog.Debug("metrics: reading flag-set metadata failed", "error", err)
		return
	}
	if version, ok := payload.Metadata[versionMetadataKey].(string); ok {
		p.metricsAggregator.SetVersion(version)
	}
}

// resolveSDKVersion reports this module's version as bare semver (no leading "v"), or
// fallbackSDKVersion when the version is unavailable. The metrics ingest endpoint validates this
// field and rejects non-semver values (a "v"-prefixed tag, "(devel)" from a source build, or
// "unknown") with HTTP 422, so the value must always be normalized.
func resolveSDKVersion() string {
	if info, ok := debug.ReadBuildInfo(); ok {
		if info.Main.Path == modulePath {
			if v := normalizeSDKVersion(info.Main.Version); v != "" {
				return v
			}
		}
		for _, dep := range info.Deps {
			if dep.Path == modulePath {
				if v := normalizeSDKVersion(dep.Version); v != "" {
					return v
				}
			}
		}
	}
	return fallbackSDKVersion
}

// normalizeSDKVersion converts a Go module version into the bare-semver form the metrics endpoint
// accepts: it trims the leading "v" (Go tags releases as "v1.2.3") and returns "" for unusable
// values ("(devel)" source builds or an empty version).
func normalizeSDKVersion(v string) string {
	v = strings.TrimPrefix(strings.TrimSpace(v), "v")
	if v == "" || strings.Contains(v, "devel") {
		return ""
	}
	return v
}

func (p *DynatraceProvider) stateLoop() {
	var grace *time.Timer
	graceC := func() <-chan time.Time {
		if grace == nil {
			return nil
		}
		return grace.C
	}
	stopGrace := func() {
		if grace != nil {
			grace.Stop()
			grace = nil
		}
	}
	defer func() {
		stopGrace()
		p.setState(openfeature.NotReadyState)
		close(p.stateLoopDoneChan)
	}()

	// fail handles a poll or commit failure: from non-Ready it just logs; from Ready it goes Stale, emits, and arms grace
	fail := func(reason string) {
		p.onFetchOutcome(false)
		if prev := p.getState(); prev != openfeature.ReadyState {
			slog.Warn("fetch failed", "state", prev, "reason", reason)
			return
		}
		p.setState(openfeature.StaleState)
		slog.Warn("fetch failed; transitioning to STALE", "reason", reason)
		p.emit(openfeature.ProviderStale, openfeature.ProviderEventDetails{Message: reason})
		stopGrace()
		grace = time.NewTimer(p.gracePeriod)
	}

	for {
		select {
		case result, ok := <-p.successChan:
			if !ok {
				return
			}
			var changed []string
			if result.Body != "" && !p.isNewerThanApplied(result) {
				// a deferred re-fetch can go out before the previous fetch's result is committed, so it may bring back an older config
				slog.Debug("ignoring a fetched config that is not newer than the applied one")
			} else if result.Body != "" {
				keys, err := p.commitFlags(result)
				if err != nil {
					fail("failed to store flags: " + err.Error())
					continue
				}
				changed = keys
				// follows the stream the new config advertises; after a failed init this opens it
				p.syncSSE(result.Body)
			}
			// a 304 also counts: the applied config is confirmed current
			p.onFetchOutcome(true)
			stopGrace()
			// NotReady covers a failed init: the first successful poll brings the provider up, so it must emit PROVIDER_READY
			if prev := p.getState(); prev != openfeature.ReadyState {
				p.setState(openfeature.ReadyState)
				slog.Info("dynatrace provider recovered to READY", "previous", prev)
				p.emit(openfeature.ProviderReady, openfeature.ProviderEventDetails{Message: "recovered"})
			}
			if len(changed) > 0 {
				p.emit(openfeature.ProviderConfigChange, openfeature.ProviderEventDetails{FlagChanges: changed})
			}

		case reason, ok := <-p.failureChan:
			if !ok {
				return
			}
			fail(reason)

		case <-graceC():
			grace = nil
			if p.getState() != openfeature.StaleState {
				continue
			}
			p.setState(openfeature.ErrorState)
			slog.Error("dynatrace provider grace period expired; transitioning to ERROR")
			p.emit(openfeature.ProviderError, openfeature.ProviderEventDetails{Message: "grace period expired; CDN unreachable"})
		}
	}
}

func (p *DynatraceProvider) getState() openfeature.State {
	if s := p.state.Load(); s != nil {
		return *s
	}
	return openfeature.NotReadyState
}

func (p *DynatraceProvider) setState(s openfeature.State) {
	p.state.Store(&s)
}

func (p *DynatraceProvider) isReady() bool {
	s := p.getState()
	return s == openfeature.ReadyState || s == openfeature.StaleState || s == openfeature.ErrorState
}

func (p *DynatraceProvider) emit(t openfeature.EventType, d openfeature.ProviderEventDetails) {
	e := openfeature.Event{ProviderName: providerName, EventType: t, ProviderEventDetails: d}
	select {
	case p.eventsChan <- e:
	default:
		slog.Warn("dynatrace provider event channel full; dropping event", "type", t)
	}
}

func mapError(flagKey string, err error) openfeature.ProviderResolutionDetail {
	var resErr openfeature.ResolutionError
	switch err.Error() {
	case model.FlagNotFoundErrorCode:
		resErr = openfeature.NewFlagNotFoundResolutionError(fmt.Sprintf("flag %q not found", flagKey))
	case model.TypeMismatchErrorCode:
		resErr = openfeature.NewTypeMismatchResolutionError(fmt.Sprintf("flag %q type mismatch", flagKey))
	case model.ParseErrorCode:
		resErr = openfeature.NewParseErrorResolutionError(fmt.Sprintf("flag %q parse error", flagKey))
	default:
		resErr = openfeature.NewGeneralResolutionError(fmt.Sprintf("flag %q evaluation error: %s", flagKey, err.Error()))
	}
	return openfeature.ProviderResolutionDetail{ResolutionError: resErr, Reason: openfeature.ErrorReason}
}

func notReadyDetail() openfeature.ProviderResolutionDetail {
	return openfeature.ProviderResolutionDetail{
		ResolutionError: openfeature.NewProviderNotReadyResolutionError("provider not initialized"),
		Reason:          openfeature.ErrorReason,
	}
}
