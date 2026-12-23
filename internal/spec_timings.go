package internal

import "time"

// SpecTimings are timings normally fixed by the spec, but shortened for this repository's e2e suite. A zero value
// keeps the provider's default.
type SpecTimings struct {
	GracePeriod              time.Duration
	SSEConnectedPollInterval time.Duration
}

// SpecTimingsOption returns a provider option applying t. The e2e suite is a separate package and cannot use the
// provider's unexported options, so the provider package sets this hook; code outside this repository cannot
// import internal packages, so users cannot reach it. The result is a dynatrace.ProviderOption, typed any
// because this package cannot import the provider package.
var SpecTimingsOption func(t SpecTimings) any
