package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	dynatrace "github.com/Dynatrace/openfeature-provider-go"
	"github.com/Dynatrace/openfeature-provider-go/internal"
	"github.com/cucumber/godog"
	"github.com/open-feature/go-sdk/openfeature"
)

const (
	// well-formed server SDK key every READY arrangement initializes with
	baseKey = "dt01.server_us_abcdef1234.de848e97a9cc4cc78aae568e65f49a9d_a1b2c3d4e5"
	// shared flag configuration fixtures from the harness submodule
	flagsDir = harnessDir + "/flags"
	// the provider's poll cadence
	pollInterval = internal.DefaultPollInterval
	// bound on one CDN attempt (KB section 2.1)
	requestTimeout = internal.RequestTimeout
	// longer than the poll cadence, so a refresh is observed
	pollTimeout = pollInterval + time.Second
	// covers the time taken by the retries for 5xx codes
	retryTimeout = 2 * time.Second
	// window over which a "continues to" assertion must keep holding
	stableWindow = 2 * time.Second
	// time a state change may take to arrive, since state rides OpenFeature events
	stateTimeout = 2 * time.Second
	// time an event may take to reach the client after the step that caused it
	eventTimeout = 5 * time.Second
	// slack added when sleeping to a tick boundary, so the tick has fired by the time we look
	tickMargin = 500 * time.Millisecond
	// how long before a tick boundary a re-fetch is requested, so it is still running when the tick fires
	shortlyBefore = 500 * time.Millisecond
	// cap on waiting for expected requests; a fetch is at most two bounded attempts
	countTimeout = 3 * requestTimeout
	// how long an exact request count must keep holding, so a stray extra request still fails
	countSettle = time.Second
	// tolerance on a measured interval; wide enough for CI jitter, narrow enough to catch a wrongly anchored cadence
	cadenceTolerance = 1500 * time.Millisecond
	// requests closer than this belong to the same poll tick (a retry follows one request timeout later)
	sameTickGap = pollInterval / 2
	// cap on waiting for the first poll tick: one interval plus a whole fetch
	firstTickTimeout = pollInterval + countTimeout
	// outlives a whole fetch (two attempts, each abandoned at the timeout), so it spans a tick
	slowResponseDelay = 4 * requestTimeout
	// takes real time without timing out, so fetch start and fetch end are far enough apart to tell apart
	slowButWithinTimeoutDelay = requestTimeout - time.Second
	// no periodic metrics flush during a scenario
	metricsFlushInterval = time.Hour
	// a cadence needs at least two ticks to measure a gap
	minTicksToCompare = 2
	// how often waitFor re-checks its condition
	waitPollStep = 100 * time.Millisecond
	// how often assertHoldsFor re-checks its condition
	holdCheckStep = 50 * time.Millisecond
	// never matches an expected count, so a failed control call fails the assertion
	requestCountUnavailable = -1
	// the one stream path the mock serves
	sseStreamPath = "/sse"
	// a step argument in double or single quotes; single quotes let the value itself carry double quotes, e.g. '"v1"'
	quoted = `("[^"]*"|'[^']*')`
	// placeholder in a scenario's stream url for the mock server's host and port
	mockserverPlaceholder = "<mockserver>"
	// covers the provider opening the stream after initialization has returned
	sseConnectTimeout = 5 * time.Second
	// covers the previous scenario's provider closing its stream
	sseDrainTimeout = 5 * time.Second
	// covers the reconnect backoff after an outage: delays double from 1s, so a few seconds down can mean ~8s waits
	sseReconnectTimeout = 45 * time.Second
	// the poll cadence while no stream is connected
	sseDisconnectedPollInterval = pollInterval
)

var (
	mock *mockServer
	// gives every scenario a unique OpenFeature domain so providers never leak across scenarios
	scenarioSeq atomic.Int64
)

func TestE2E(t *testing.T) {
	suite := godog.TestSuite{
		Name: "cdn",
		TestSuiteInitializer: func(sc *godog.TestSuiteContext) {
			sc.AfterSuite(func() {
				if mock != nil {
					_ = mock.stop(context.Background())
				}
			})
		},
		ScenarioInitializer: initializeScenario,
		Options: &godog.Options{
			Format:   "pretty",
			Paths:    []string{filepath.Join(harnessDir, "gherkin")},
			Strict:   true,
			TestingT: t,
		},
	}
	if suite.Run() != 0 {
		t.Fatal("cdn e2e suite failed")
	}
}

// scenario holds one scenario's state, shared across its steps; each one binds a fresh provider to its own OpenFeature domain.
type scenario struct {
	domain  string
	client  *openfeature.Client
	sdkKey  string
	options []dynatrace.ProviderOption
	// the registered provider, for the steps that reach into it
	provider *dynatrace.DynatraceProvider

	initError error
	// baseline for "further request" counts, reset by every clock-advancing step
	countBaseline int
	// when initialization returned; the polling timer and every tick boundary are anchored here
	pollingStartedAtMs int64
	// CDN responses currently set on the mock, so a delay can be layered onto them
	cdnResponses []cdnResponse
	// Retry-After the CDN was set up with, so a scenario can wait that window out
	retryAfter time.Duration
	// poll interval while the SSE stream is connected, from the harness timings
	sseConnectedPollInterval time.Duration
	// how long the provider stays STALE before ERROR, from the harness timings
	gracePeriod time.Duration
	// set when the scenario disables SSE, so an advertised stream is not expected to connect
	sseDisabled bool

	// provider events seen on this scenario's client, in arrival order
	eventsMu sync.Mutex
	events   []recordedEvent
	// index into events; each "a PROVIDER_* event is emitted" step consumes one
	eventCursor int
}

type recordedEvent struct {
	eventType openfeature.EventType
	details   openfeature.EventDetails
}

// timings are the harness's adjusted timings: every scenario runs with these, and all other timings stay at
// production defaults.
type timings struct {
	SSEConnectedPollIntervalMs int64 `json:"SSE_CONNECTED_POLL_INTERVAL_MS"`
	GracePeriodMs              int64 `json:"GRACE_PERIOD_MS"`
}

func initializeScenario(sc *godog.ScenarioContext) {
	s := &scenario{}

	sc.Before(func(ctx context.Context, _ *godog.Scenario) (context.Context, error) {
		s.domain = fmt.Sprintf("e2e-test-%d", scenarioSeq.Add(1))
		s.client = openfeature.NewClient(s.domain)
		s.eventsMu.Lock()
		s.events = nil
		s.eventCursor = 0
		s.eventsMu.Unlock()
		for _, eventType := range []openfeature.EventType{
			openfeature.ProviderReady, openfeature.ProviderConfigChange, openfeature.ProviderStale, openfeature.ProviderError,
		} {
			record := func(details openfeature.EventDetails) {
				s.eventsMu.Lock()
				defer s.eventsMu.Unlock()
				s.events = append(s.events, recordedEvent{eventType: eventType, details: details})
			}
			s.client.AddHandler(eventType, &record)
		}
		if mock != nil {
			// the previous scenario's provider is shut down, but the mock notices its closed stream a moment later
			if err := waitFor(sseDrainTimeout, func() bool { return sseClients() == 0 }); err != nil {
				return ctx, errors.New("SSE clients from the previous scenario are still connected")
			}
			return ctx, mock.reset()
		}
		return ctx, nil
	})
	sc.After(func(ctx context.Context, _ *godog.Scenario, _ error) (context.Context, error) {
		openfeature.Shutdown()
		return ctx, nil
	})

	// GIVEN
	sc.Step(`^a mock server is running$`, s.aMockServerIsRunning)
	sc.Step(`^the SDK key "([^"]*)"$`, s.theSDKKey)
	sc.Step(`^the CDN serves the "([^"]*)" flag configuration$`, s.theCDNServesTheFlagConfiguration)
	sc.Step(`^the CDN serves the "([^"]*)" flag configuration advertising an SSE stream at url "([^"]*)"$`, s.theCDNServesTheFlagConfigurationAdvertisingAnSSEStreamAtURL)
	sc.Step(`^SSE is disabled by configuration$`, s.sseIsDisabledByConfiguration)
	sc.Step(`^an initialized, READY provider serving the "([^"]*)" flag configuration(?: with "([^"]*)" header `+quoted+`)?$`, s.anInitializedReadyProviderServingTheFlagConfiguration)
	sc.Step(`^the CDN responds slower than the request timeout$`, s.theCDNRespondsSlowerThanTheRequestTimeout)
	sc.Step(`^the CDN responds slowly but within the request timeout$`, s.theCDNRespondsSlowlyButWithinTheRequestTimeout)

	// WHEN
	sc.Step(`^the provider is initialized$`, s.theProviderIsInitialized)
	sc.Step(`^the CDN responds with status (\d+)$`, s.theCDNRespondsWithStatus)
	sc.Step(`^the CDN responds with status (\d+) and body ("[^"]*"|null)$`, s.theCDNRespondsWithStatusAndBody)
	sc.Step(`^the CDN responds with status (\d+) and the "([^"]*)" flag configuration with "([^"]*)" header `+quoted+`$`, s.theCDNRespondsWithStatusAndTheFlagConfigurationWithHeader)
	sc.Step(`^the CDN responds (\d+) then (\d+) with the "([^"]*)" configuration$`, s.theCDNRespondsThenWithTheConfiguration)
	sc.Step(`^the CDN responds with status (\d+) and Retry-After (\d+) seconds$`, s.theCDNRespondsWithStatusAndRetryAfterSeconds)
	sc.Step(`^polling triggers a configuration refetch$`, s.pollingTriggersAConfigurationRefetch)
	sc.Step(`^(\d+) poll intervals? elapses?$`, s.pollIntervalsElapse)
	sc.Step(`^the next poll tick arrives$`, s.theNextPollTickArrives)
	sc.Step(`^the server emits an SSE message '([^']*)'$`, s.theServerEmitsAnSSEMessage)
	sc.Step(`^the Retry-After window expires$`, s.theRetryAfterWindowExpires)
	sc.Step(`^an SSE re-fetch is triggered shortly before the next poll tick$`, s.anSSERefetchIsTriggeredShortlyBeforeTheNextPollTick)
	sc.Step(`^the SSE stream drops for (\d+) seconds and reconnects$`, s.theSSEStreamDropsForSecondsAndReconnects)
	sc.Step(`^the SSE stream drops and stays down$`, s.theSSEStreamDropsAndStaysDown)
	sc.Step(`^the GRACE_PERIOD expires$`, s.theGracePeriodExpires)
	sc.Step(`^the provider is shut down$`, s.theProviderIsShutDown)

	// THEN
	sc.Step(`^initialization succeeds$`, s.initializationSucceeds)
	sc.Step(`^initialization fails$`, s.initializationFails)
	sc.Step(`^the provider state is "([^"]*)"$`, s.theProviderStateIs)
	sc.Step(`^the initial CDN request has no "([^"]*)" header$`, s.theInitialCDNRequestHasNoHeader)
	sc.Step(`^the (\d+)\. CDN request has the "([^"]*)" header `+quoted+`$`, s.theCDNRequestHasTheHeader)
	sc.Step(`^the CDN has received (\d+) further requests?$`, s.theCDNHasReceivedFurtherRequests)
	sc.Step(`^the CDN received (\d+) requests?$`, s.theCDNReceivedRequests)
	sc.Step(`^the provider has an SSE connection to "([^"]*)"$`, s.theProviderHasAnSSEConnectionTo)
	sc.Step(`^the provider opens no SSE connection$`, s.theProviderOpensNoSSEConnection)
	sc.Step(`^the active poll interval is the SSE_CONNECTED_POLL_INTERVAL$`, s.theActivePollIntervalIsTheSSEConnectedPollInterval)
	sc.Step(`^the active poll interval is the SSE_DISCONNECTED_POLL_INTERVAL$`, s.theActivePollIntervalIsTheSSEDisconnectedPollInterval)
	sc.Step(`^a (PROVIDER_[A-Z_]+) event is emitted$`, s.aProviderEventIsEmitted)
	sc.Step(`^no (PROVIDER_[A-Z_]+) event is emitted$`, s.noProviderEventIsEmitted)
	sc.Step(`^the provider closes the SSE connection$`, s.theProviderClosesTheSSEConnection)
	sc.Step(`^a message after shutdown triggers no CDN request$`, s.aMessageAfterShutdownTriggersNoCDNRequest)
	sc.Step(`^consecutive poll ticks are one poll interval apart$`, s.consecutivePollTicksAreOnePollIntervalApart)
	sc.Step(`^the first poll tick is one poll interval after initialization completed$`, s.theFirstPollTickIsOnePollIntervalAfterInitializationCompleted)
	sc.Step(`^a PROVIDER_CONFIGURATION_CHANGED event is emitted with changed flag "([^"]*)"$`, s.aConfigurationChangedEventIsEmittedWithChangedFlag)
	sc.Step(`^flag "([^"]*)" evaluates to (\w+)$`, s.flagEvaluatesTo)
	sc.Step(`^flag "([^"]*)" eventually evaluates to (\w+)$`, s.flagEventuallyEvaluatesTo)
	sc.Step(`^flag "([^"]*)" continues to evaluate to (\w+)$`, s.flagContinuesToEvaluateTo)
	sc.Step(`^evaluating flag "([^"]*)" returns a Flag-Not-Found error$`, s.evaluatingFlagReturnsAFlagNotFoundError)
}

// GIVEN

func (s *scenario) aMockServerIsRunning() error {
	if mock == nil {
		m, err := startMockServer(context.Background())
		if err != nil {
			return err
		}
		mock = m
		if err := mock.reset(); err != nil {
			return err
		}
	}
	// every scenario runs with the harness timings; SSE stays on unless a scenario disables it
	t, err := loadTimings()
	if err != nil {
		return err
	}
	s.sseConnectedPollInterval = time.Duration(t.SSEConnectedPollIntervalMs) * time.Millisecond
	s.gracePeriod = time.Duration(t.GracePeriodMs) * time.Millisecond
	s.options = []dynatrace.ProviderOption{
		dynatrace.WithConfigOrigin(mock.origin),
		dynatrace.WithMetricsOrigin(mock.origin),
		dynatrace.WithMetricsFlushInterval(metricsFlushInterval),
		specTimings(internal.SpecTimings{GracePeriod: s.gracePeriod, SSEConnectedPollInterval: s.sseConnectedPollInterval}),
	}
	return nil
}

func (s *scenario) theSDKKey(key string) error {
	s.sdkKey = key
	return nil
}

func (s *scenario) theCDNServesTheFlagConfiguration(name string) error {
	body, err := loadFlagConfig(name)
	if err != nil {
		return err
	}
	return s.setCDNResponses(buildCDNResponse(http.StatusOK, body))
}

// serves the fixture with a flat SSE url added to its config; "<mockserver>" in the url stands for the mock's host and port
func (s *scenario) theCDNServesTheFlagConfigurationAdvertisingAnSSEStreamAtURL(name, streamURL string) error {
	body, err := loadFlagConfig(name)
	if err != nil {
		return err
	}
	var config map[string]any
	if err := json.Unmarshal([]byte(body), &config); err != nil {
		return fmt.Errorf("parse flag config fixture %s: %w", name, err)
	}
	mockHost := strings.TrimPrefix(mock.origin, "http://")
	config["eventStreams"] = []map[string]string{
		{"type": "sse", "url": strings.ReplaceAll(streamURL, mockserverPlaceholder, mockHost)},
	}
	advertised, err := json.Marshal(config)
	if err != nil {
		return err
	}
	return s.setCDNResponses(buildCDNResponse(http.StatusOK, string(advertised)))
}

func (s *scenario) sseIsDisabledByConfiguration() error {
	s.options = append(s.options, dynatrace.WithSSEDisabled())
	s.sseDisabled = true
	return nil
}

// header is empty when the step has no "with ... header ..." suffix
func (s *scenario) anInitializedReadyProviderServingTheFlagConfiguration(name, header, value string) error {
	body, err := loadFlagConfig(name)
	if err != nil {
		return err
	}
	response := buildCDNResponse(http.StatusOK, body)
	if header != "" {
		response = response.withHeader(header, unquote(value))
	}
	s.sdkKey = baseKey
	if err := s.setCDNResponses(response); err != nil {
		return err
	}
	if err := s.registerProviderWithSDK(); err != nil {
		return err
	}
	if got := s.client.State(); got != openfeature.ReadyState {
		return fmt.Errorf("expected READY after arrangement, got %s", got)
	}
	if err := s.awaitSSECatchUp(body); err != nil {
		return err
	}
	// end of arrangement: counts and tick boundaries run from here
	s.pollingStartedAtMs = nowMs()
	return s.resetCountBaseline()
}

// awaitSSECatchUp waits, when body advertises a stream, for the stream to connect and its catch-up fetch to
// land, so a CDN response set up after the arrangement cannot race that fetch
func (s *scenario) awaitSSECatchUp(body string) error {
	if _, advertised := internal.ParseSSEURL(body, mock.origin); !advertised || s.sseDisabled {
		return nil
	}
	if err := waitFor(sseConnectTimeout, func() bool { return sseClients() >= 1 }); err != nil {
		return fmt.Errorf("provider did not connect to the advertised stream: saw %d SSE client(s)", sseClients())
	}
	const initAndCatchUpFetches = 2
	if err := waitFor(countTimeout, func() bool { return totalRequests() >= initAndCatchUpFetches }); err != nil {
		return fmt.Errorf("expected the catch-up fetch after connecting, saw %d CDN request(s)", totalRequests())
	}
	return nil
}

func (s *scenario) theCDNRespondsSlowerThanTheRequestTimeout() error {
	return s.delayCDNResponses(slowResponseDelay)
}

func (s *scenario) theCDNRespondsSlowlyButWithinTheRequestTimeout() error {
	return s.delayCDNResponses(slowButWithinTimeoutDelay)
}

// WHEN

func (s *scenario) theProviderIsInitialized() error {
	s.initError = s.registerProviderWithSDK()
	// anchor, not baseline: a scenario with no arrangement counts the requests initialization made
	s.pollingStartedAtMs = nowMs()
	return nil
}

func (s *scenario) theCDNRespondsWithStatus(code int) error {
	return s.setCDNResponses(buildCDNResponse(code))
}

// unquoted null is an absent body, as opposed to the empty-string body ""
func (s *scenario) theCDNRespondsWithStatusAndBody(code int, body string) error {
	if body == "null" {
		return s.setCDNResponses(buildCDNResponse(code))
	}
	return s.setCDNResponses(buildCDNResponse(code, strings.Trim(body, `"`)))
}

func (s *scenario) theCDNRespondsWithStatusAndTheFlagConfigurationWithHeader(code int, name, header, value string) error {
	body, err := loadFlagConfig(name)
	if err != nil {
		return err
	}
	return s.setCDNResponses(buildCDNResponse(code, body).withHeader(header, unquote(value)))
}

func (s *scenario) theCDNRespondsThenWithTheConfiguration(first, second int, name string) error {
	body, err := loadFlagConfig(name)
	if err != nil {
		return err
	}
	return s.setCDNResponses(buildCDNResponse(first), buildCDNResponse(second, body))
}

func (s *scenario) theCDNRespondsWithStatusAndRetryAfterSeconds(code, seconds int) error {
	s.retryAfter = time.Duration(seconds) * time.Second
	return s.setCDNResponses(buildCDNResponse(code).withHeader("Retry-After", strconv.Itoa(seconds)))
}

func (s *scenario) pollingTriggersAConfigurationRefetch() error {
	baseline, err := mock.countCDNRequests()
	if err != nil {
		return err
	}
	return waitFor(pollTimeout, func() bool {
		n, err := mock.countCDNRequests()
		return err == nil && n > baseline
	})
}

// baseline is taken before sleeping, so the next assertion counts what these intervals produced
func (s *scenario) pollIntervalsElapse(intervals int) error {
	if err := s.resetCountBaseline(); err != nil {
		return err
	}
	sleepUntil(s.computeNextTickAtMs() + int64(intervals-1)*pollInterval.Milliseconds() + tickMargin.Milliseconds())
	return nil
}

// waits for the next cadence-anchored tick, not a duration; the Retry-After window expiring does not itself fetch
func (s *scenario) theNextPollTickArrives() error {
	if err := s.resetCountBaseline(); err != nil {
		return err
	}
	sleepUntil(s.computeNextTickAtMs() + tickMargin.Milliseconds())
	return nil
}

func (s *scenario) theRetryAfterWindowExpires() error {
	if err := s.resetCountBaseline(); err != nil {
		return err
	}
	time.Sleep(s.retryAfter + tickMargin)
	return nil
}

// a message only reaches a provider that is subscribed, so this waits for the stream first
func (s *scenario) theServerEmitsAnSSEMessage(payload string) error {
	if err := waitFor(sseConnectTimeout, func() bool { return sseClients() >= 1 }); err != nil {
		return errors.New("no SSE client is connected to receive the message")
	}
	return mock.emitSSE(payload)
}

// The scenario's config advertises no stream, and connecting one would switch the provider to the SSE-connected
// cadence, which this scenario exists to measure. So the re-fetch is requested as the SSE handler would.
func (s *scenario) anSSERefetchIsTriggeredShortlyBeforeTheNextPollTick() error {
	sleepUntil(s.computeNextTickAtMs() - shortlyBefore.Milliseconds())
	before, err := mock.countCDNRequests()
	if err != nil {
		return err
	}
	if err := s.requestOutOfBandFetch(); err != nil {
		return err
	}
	// the re-fetch runs on the poller goroutine, so wait for its request to reach the CDN; otherwise it lands
	// after the next step takes its baseline and is miscounted as the contended tick's
	if err := waitFor(shortlyBefore, func() bool { return totalRequests() > before }); err != nil {
		return errors.New("the re-fetch made no CDN request")
	}
	return nil
}

// the mock refuses new connections for the outage, so the stream must first be gone and then come back
func (s *scenario) theSSEStreamDropsForSecondsAndReconnects(seconds int) error {
	outage := float64(seconds)
	if err := mock.dropSSE(&outage); err != nil {
		return err
	}
	if err := waitFor(sseDrainTimeout, func() bool { return sseClients() == 0 }); err != nil {
		return errors.New("the SSE stream did not drop")
	}
	if err := waitFor(sseReconnectTimeout, func() bool { return sseClients() >= 1 }); err != nil {
		return fmt.Errorf("SSE did not reconnect after the %ds outage", seconds)
	}
	return nil
}

// the mock refuses new connections until it is reset
func (s *scenario) theSSEStreamDropsAndStaysDown() error {
	if err := mock.dropSSE(nil); err != nil {
		return err
	}
	if err := waitFor(sseDrainTimeout, func() bool { return sseClients() == 0 }); err != nil {
		return errors.New("the SSE stream did not drop")
	}
	return nil
}

func (s *scenario) theGracePeriodExpires() error {
	if err := waitFor(s.gracePeriod+stateTimeout, func() bool { return s.client.State() == openfeature.ErrorState }); err != nil {
		return fmt.Errorf("provider did not reach ERROR within the %s grace period, state %s", s.gracePeriod, s.client.State())
	}
	return nil
}

func (s *scenario) theProviderIsShutDown() error {
	openfeature.Shutdown()
	return nil
}

// specTimings shortens timings the spec fixes to the harness's. They are not part of the provider's API, so they
// are set through the hook in internal.
func specTimings(t internal.SpecTimings) dynatrace.ProviderOption {
	opt, ok := internal.SpecTimingsOption(t).(dynatrace.ProviderOption)
	if !ok {
		panic("internal.SpecTimingsOption did not return a dynatrace.ProviderOption")
	}
	return opt
}

// requestOutOfBandFetch asks the provider's poller for a fetch outside its cadence. The poller is unexported and
// this is a separate package, so it is read by reflection.
func (s *scenario) requestOutOfBandFetch() error {
	if s.provider == nil {
		return errors.New("provider has not been initialized")
	}
	field := reflect.ValueOf(s.provider).Elem().FieldByName("poller")
	if !field.IsValid() {
		return errors.New("provider has no poller field")
	}
	poller, ok := reflect.NewAt(field.Type(), unsafe.Pointer(field.UnsafeAddr())).Elem().Interface().(*internal.Poller)
	if !ok || poller == nil {
		return errors.New("provider has no running poller")
	}
	poller.RequestOutOfBandFetch(0, false)
	return nil
}

// THEN

func (s *scenario) initializationSucceeds() error {
	if s.initError != nil {
		return fmt.Errorf("expected init to succeed but got: %w", s.initError)
	}
	return nil
}

func (s *scenario) initializationFails() error {
	if s.initError == nil {
		return errors.New("expected initialization to fail")
	}
	return nil
}

// state reaches the client over an OpenFeature event, so allow it a moment to arrive
func (s *scenario) theProviderStateIs(want string) error {
	if err := waitFor(stateTimeout, func() bool { return string(s.client.State()) == want }); err != nil {
		return fmt.Errorf("expected provider state %s, got %s", want, s.client.State())
	}
	return nil
}

func (s *scenario) theInitialCDNRequestHasNoHeader(header string) error {
	req, err := getNthCDNRequest(0)
	if err != nil {
		return err
	}
	if _, ok := req.getHeader(header); ok {
		return fmt.Errorf("initial request unexpectedly carried header: %s", header)
	}
	return nil
}

func (s *scenario) theCDNRequestHasTheHeader(index int, header, value string) error {
	value = unquote(value)
	req, err := getNthCDNRequest(index - 1)
	if err != nil {
		return err
	}
	got, ok := req.getHeader(header)
	if !ok {
		return fmt.Errorf("%d. CDN request missing expected header: %s", index, header)
	}
	if got != value {
		return fmt.Errorf("%d. CDN request %s header mismatch: expected %q, got %q", index, header, value, got)
	}
	return nil
}

// the count must settle, not merely be reached: these are upper bounds, which only hold if they keep holding
func (s *scenario) theCDNHasReceivedFurtherRequests(count int) error {
	if count > 0 {
		if err := waitFor(countTimeout, func() bool { return s.countFurtherRequests() >= count }); err != nil {
			return fmt.Errorf("expected %d further CDN request(s), saw %d", count, s.countFurtherRequests())
		}
	}
	if err := assertHoldsFor(countSettle, func() bool { return s.countFurtherRequests() == count }); err != nil {
		return fmt.Errorf("expected %d further CDN request(s), saw %d", count, s.countFurtherRequests())
	}
	return s.resetCountBaseline()
}

// absolute count since the mock was reset, unlike the "further requests" step; it must settle like that
// step does, so a stray extra request still fails
func (s *scenario) theCDNReceivedRequests(count int) error {
	if count > 0 {
		if err := waitFor(countTimeout, func() bool { return totalRequests() >= count }); err != nil {
			return fmt.Errorf("expected %d CDN request(s), saw %d", count, totalRequests())
		}
	}
	if err := assertHoldsFor(countSettle, func() bool { return totalRequests() == count }); err != nil {
		return fmt.Errorf("expected %d CDN request(s), saw %d", count, totalRequests())
	}
	return nil
}

// the mock only reports a client count, and only serves one stream path, so the path can be checked but not read back
func (s *scenario) theProviderHasAnSSEConnectionTo(path string) error {
	if path != sseStreamPath {
		return fmt.Errorf("the mock only serves %s, so a connection to %s cannot exist", sseStreamPath, path)
	}
	if err := waitFor(sseConnectTimeout, func() bool { return sseClients() >= 1 }); err != nil {
		return fmt.Errorf("provider did not connect to %s: saw %d SSE client(s)", path, sseClients())
	}
	return nil
}

// the absence must hold, not merely be true once: a stream that is retrying would connect a moment later
func (s *scenario) theProviderOpensNoSSEConnection() error {
	if err := assertHoldsFor(countSettle, func() bool { return sseClients() == 0 }); err != nil {
		return fmt.Errorf("expected no SSE connection, saw %d client(s)", sseClients())
	}
	return nil
}

// the cadence itself isn't observable black-box, so it is asserted by its consequence: with SSE connected no fetch
// may arrive for longer than the disconnected cadence would allow
func (s *scenario) theActivePollIntervalIsTheSSEConnectedPollInterval() error {
	const initAndCatchUpFetches = 2
	if err := waitFor(stateTimeout, func() bool { return totalRequests() >= initAndCatchUpFetches }); err != nil {
		return fmt.Errorf("expected the catch-up fetch after connecting, saw %d CDN request(s)", totalRequests())
	}
	window := sseDisconnectedPollInterval + cadenceTolerance
	before, err := mock.countCDNRequests()
	if err != nil {
		return err
	}
	time.Sleep(window)
	after, err := mock.countCDNRequests()
	if err != nil {
		return err
	}
	if after != before {
		return fmt.Errorf("provider kept fetching within %s (%d new request(s)), so polling did not relax to the %s interval",
			window, after-before, s.sseConnectedPollInterval)
	}
	return nil
}

// a fetch must arrive within the disconnected cadence; with the stream still counted as connected the next tick
// would be a whole SSE_CONNECTED_POLL_INTERVAL away
func (s *scenario) theActivePollIntervalIsTheSSEDisconnectedPollInterval() error {
	before, err := mock.countCDNRequests()
	if err != nil {
		return err
	}
	if err := waitFor(sseDisconnectedPollInterval+cadenceTolerance, func() bool { return totalRequests() > before }); err != nil {
		return fmt.Errorf("no CDN request within the %s disconnected poll interval", sseDisconnectedPollInterval)
	}
	// switching the cadence re-anchored it, so later tick boundaries run from the tick just observed
	s.pollingStartedAtMs = nowMs()
	return nil
}

func (s *scenario) aProviderEventIsEmitted(name string) error {
	_, err := s.consumeEvent(openfeature.EventType(name))
	return err
}

// whole scenario, not from the cursor: an event that was already consumed must still fail
func (s *scenario) noProviderEventIsEmitted(name string) error {
	unwanted := openfeature.EventType(name)
	noneSeen := func() bool {
		s.eventsMu.Lock()
		defer s.eventsMu.Unlock()
		return !slices.ContainsFunc(s.events, func(e recordedEvent) bool { return e.eventType == unwanted })
	}
	// hold it: an event the earlier steps caused may still be on its way to the client
	if err := assertHoldsFor(countSettle, noneSeen); err != nil {
		return fmt.Errorf("provider unexpectedly emitted %s", name)
	}
	return nil
}

// consumeEvent returns the next recorded event of the expected type and advances the cursor past it, so repeated
// steps (READY at startup and READY again after recovery) consume distinct events.
func (s *scenario) consumeEvent(expected openfeature.EventType) (openfeature.EventDetails, error) {
	var found *openfeature.EventDetails
	var seen []openfeature.EventType
	next := func() bool {
		s.eventsMu.Lock()
		defer s.eventsMu.Unlock()
		seen = seen[:0]
		for i := s.eventCursor; i < len(s.events); i++ {
			if s.events[i].eventType == expected {
				s.eventCursor = i + 1
				found = &s.events[i].details
				return true
			}
			seen = append(seen, s.events[i].eventType)
		}
		return false
	}
	if err := waitFor(eventTimeout, next); err != nil {
		return openfeature.EventDetails{}, fmt.Errorf("no %s event emitted within %s; saw %v", expected, eventTimeout, seen)
	}
	return *found, nil
}

func (s *scenario) theProviderClosesTheSSEConnection() error {
	if err := waitFor(sseDrainTimeout, func() bool { return sseClients() == 0 }); err != nil {
		return fmt.Errorf("provider did not close the SSE connection: %d client(s) still connected", sseClients())
	}
	return nil
}

func (s *scenario) aMessageAfterShutdownTriggersNoCDNRequest() error {
	before, err := mock.countCDNRequests()
	if err != nil {
		return err
	}
	if err := mock.emitSSE(`{"type":"refetchConfig","lastModified":1704153600}`); err != nil {
		return err
	}
	if err := assertHoldsFor(stableWindow, func() bool { return totalRequests() == before }); err != nil {
		return errors.New("a shut-down provider still fetched on an SSE message")
	}
	return nil
}

// the cadence is anchored to when each fetch was issued, not when it finished
func (s *scenario) consecutivePollTicksAreOnePollIntervalApart() error {
	reqs, err := mock.fetchCDNRequests()
	if err != nil {
		return err
	}
	// arrival of the first request of each tick; requests under half an interval apart are one tick's attempts
	var ticks []int64
	for i, r := range reqs {
		if i == 0 || r.ReceivedAtMs-reqs[i-1].ReceivedAtMs >= sameTickGap.Milliseconds() {
			ticks = append(ticks, r.ReceivedAtMs)
		}
	}
	if len(ticks) < minTicksToCompare {
		return fmt.Errorf("need at least %d poll ticks to compare, saw %d", minTicksToCompare, len(ticks))
	}
	for i := 1; i < len(ticks); i++ {
		if err := assertCadence(ticks[i]-ticks[i-1], fmt.Sprintf("gap between poll tick %d and %d", i, i+1)); err != nil {
			return err
		}
	}
	return nil
}

// the polling timer starts once initialization has finished, not when it began
func (s *scenario) theFirstPollTickIsOnePollIntervalAfterInitializationCompleted() error {
	anchor := s.pollingStartedAtMs
	var first int64
	found := func() bool {
		reqs, err := mock.fetchCDNRequests()
		if err != nil {
			return false
		}
		for _, r := range reqs {
			if r.ReceivedAtMs > anchor {
				first = r.ReceivedAtMs
				return true
			}
		}
		return false
	}
	if err := waitFor(firstTickTimeout, found); err != nil {
		return errors.New("no poll tick observed after initialization completed")
	}
	return assertCadence(first-anchor, "gap between initialization completing and the first poll tick")
}

func (s *scenario) aConfigurationChangedEventIsEmittedWithChangedFlag(flag string) error {
	details, err := s.consumeEvent(openfeature.ProviderConfigChange)
	if err != nil {
		return err
	}
	if !slices.Contains(details.FlagChanges, flag) {
		return fmt.Errorf("PROVIDER_CONFIGURATION_CHANGED changed flags %v do not include %s", details.FlagChanges, flag)
	}
	return nil
}

func (s *scenario) flagEvaluatesTo(flag, expected string) error {
	want, err := strconv.ParseBool(expected)
	if err != nil {
		return err
	}
	if !s.isFlagValue(flag, want) {
		return fmt.Errorf("flag %s did not evaluate to %s", flag, expected)
	}
	return nil
}

func (s *scenario) flagEventuallyEvaluatesTo(flag, expected string) error {
	want, err := strconv.ParseBool(expected)
	if err != nil {
		return err
	}
	if err := waitFor(retryTimeout, func() bool { return s.isFlagValue(flag, want) }); err != nil {
		return fmt.Errorf("flag %s did not eventually evaluate to %s", flag, expected)
	}
	return nil
}

func (s *scenario) flagContinuesToEvaluateTo(flag, expected string) error {
	if err := s.flagEvaluatesTo(flag, expected); err != nil {
		return err
	}
	want, _ := strconv.ParseBool(expected)
	if err := assertHoldsFor(stableWindow, func() bool { return s.isFlagValue(flag, want) }); err != nil {
		return fmt.Errorf("flag %s changed away from %s", flag, expected)
	}
	return nil
}

func (s *scenario) evaluatingFlagReturnsAFlagNotFoundError(flag string) error {
	details, _ := s.client.BooleanValueDetails(context.Background(), flag, false, openfeature.EvaluationContext{})
	if details.ErrorCode != openfeature.FlagNotFoundCode {
		return fmt.Errorf("expected FLAG_NOT_FOUND for unknown flag %s, got %q", flag, details.ErrorCode)
	}
	return nil
}

// setCDNResponses sets the CDN responses on the mock and remembers them, so a later step can layer a delay onto them.
func (s *scenario) setCDNResponses(responses ...cdnResponse) error {
	s.cdnResponses = responses
	return mock.setCDNResponses(responses)
}

// delayCDNResponses holds back every current CDN response by delay before the mock answers.
func (s *scenario) delayCDNResponses(delay time.Duration) error {
	if len(s.cdnResponses) == 0 {
		return errors.New("no CDN response set to delay")
	}
	for i := range s.cdnResponses {
		s.cdnResponses[i] = s.cdnResponses[i].withDelay(delay)
	}
	return mock.setCDNResponses(s.cdnResponses)
}

// registerProviderWithSDK embeds a fresh provider under this scenario's domain; a malformed key fails in NewProvider, leaving the domain unbound.
func (s *scenario) registerProviderWithSDK() error {
	provider, err := dynatrace.NewProvider(s.sdkKey, s.options...)
	if err != nil {
		return err
	}
	s.provider = provider
	return openfeature.SetNamedProviderAndWait(s.domain, provider)
}

// resetCountBaseline makes later "further request" counts start from the current request count.
func (s *scenario) resetCountBaseline() error {
	n, err := mock.countCDNRequests()
	if err != nil {
		return err
	}
	s.countBaseline = n
	return nil
}

// countFurtherRequests returns the number of CDN requests received since the count baseline.
func (s *scenario) countFurtherRequests() int {
	n, err := mock.countCDNRequests()
	if err != nil {
		return requestCountUnavailable
	}
	return n - s.countBaseline
}

// computeNextTickAtMs returns the next tick boundary on the cadence anchored at pollingStartedAtMs.
func (s *scenario) computeNextTickAtMs() int64 {
	period := pollInterval.Milliseconds()
	elapsed := nowMs() - s.pollingStartedAtMs
	return s.pollingStartedAtMs + (elapsed/period+1)*period
}

// sseClients returns the number of SSE clients connected to the mock, or requestCountUnavailable if it cannot be read.
func sseClients() int {
	n, err := mock.sseClientCount()
	if err != nil {
		return requestCountUnavailable
	}
	return n
}

// getNthCDNRequest returns the 0-indexed recorded CDN request, failing if fewer were received.
func getNthCDNRequest(index int) (recordedRequest, error) {
	reqs, err := mock.fetchCDNRequests()
	if err != nil {
		return recordedRequest{}, err
	}
	if len(reqs) <= index {
		return recordedRequest{}, fmt.Errorf("expected at least %d CDN request(s), saw %d", index+1, len(reqs))
	}
	return reqs[index], nil
}

// isFlagValue reports whether the flag evaluates to expected; it defaults to the opposite, so a missing flag never masquerades as the expected value.
func (s *scenario) isFlagValue(flag string, expected bool) bool {
	return s.client.Boolean(context.Background(), flag, !expected, openfeature.EvaluationContext{}) == expected
}

// assertCadence fails unless measuredMs is within cadenceTolerance of one poll interval.
func assertCadence(measuredMs int64, what string) error {
	return assertCadenceNear(measuredMs, pollInterval, what)
}

// assertCadenceNear fails unless measuredMs is within cadenceTolerance of expected.
func assertCadenceNear(measuredMs int64, expected time.Duration, what string) error {
	if diff := measuredMs - expected.Milliseconds(); diff > cadenceTolerance.Milliseconds() || -diff > cadenceTolerance.Milliseconds() {
		return fmt.Errorf("%s was %dms, expected %dms +/- %dms", what, measuredMs, expected.Milliseconds(), cadenceTolerance.Milliseconds())
	}
	return nil
}

// totalRequests returns the CDN requests received since the mock was reset, or requestCountUnavailable if it cannot be read.
// Baselines are read with mock.countCDNRequests instead, so an unavailable count fails the step rather than
// matching a later one.
func totalRequests() int {
	n, err := mock.countCDNRequests()
	if err != nil {
		return requestCountUnavailable
	}
	return n
}

// unquote strips the outer quotes a quoted step argument was captured with.
func unquote(arg string) string {
	if len(arg) >= 2 && (arg[0] == '"' || arg[0] == '\'') && arg[len(arg)-1] == arg[0] {
		return arg[1 : len(arg)-1]
	}
	return arg
}

// loadTimings returns the harness's adjusted timings.
func loadTimings() (timings, error) {
	raw, err := os.ReadFile(filepath.Join(harnessDir, "gherkin", "timings.json"))
	if err != nil {
		return timings{}, fmt.Errorf("read harness timings: %w", err)
	}
	var t timings
	if err := json.Unmarshal(raw, &t); err != nil {
		return timings{}, fmt.Errorf("parse harness timings: %w", err)
	}
	if t.SSEConnectedPollIntervalMs <= 0 {
		return timings{}, errors.New("harness timings carry no SSE_CONNECTED_POLL_INTERVAL_MS")
	}
	if t.GracePeriodMs <= 0 {
		return timings{}, errors.New("harness timings carry no GRACE_PERIOD_MS")
	}
	return t, nil
}

// loadFlagConfig returns a flag configuration fixture from the harness by name, e.g. "flags-v1".
func loadFlagConfig(name string) (string, error) {
	raw, err := os.ReadFile(filepath.Join(flagsDir, name+".json"))
	if err != nil {
		return "", fmt.Errorf("read flag config fixture %s: %w", name, err)
	}
	return string(raw), nil
}

// waitFor polls cond until it holds, failing once timeout passes.
func waitFor(timeout time.Duration, cond func() bool) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return nil
		}
		time.Sleep(waitPollStep)
	}
	if cond() {
		return nil
	}
	return fmt.Errorf("condition not met within %s", timeout)
}

// assertHoldsFor fails if cond stops holding at any point during duration.
func assertHoldsFor(duration time.Duration, cond func() bool) error {
	deadline := time.Now().Add(duration)
	for time.Now().Before(deadline) {
		if !cond() {
			return errors.New("condition stopped holding")
		}
		time.Sleep(holdCheckStep)
	}
	if !cond() {
		return errors.New("condition stopped holding")
	}
	return nil
}

// sleepUntil sleeps until the given epoch milliseconds, returning at once if that time has passed.
func sleepUntil(epochMs int64) {
	if remaining := epochMs - nowMs(); remaining > 0 {
		time.Sleep(time.Duration(remaining) * time.Millisecond)
	}
}

// nowMs returns the current time in epoch milliseconds, the unit the mock stamps requests with.
func nowMs() int64 {
	return time.Now().UnixMilli()
}
