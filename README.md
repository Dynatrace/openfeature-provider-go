# Dynatrace OpenFeature Provider for Go

[![CI](https://github.com/Dynatrace/openfeature-provider-go/actions/workflows/ci.yml/badge.svg)](https://github.com/Dynatrace/openfeature-provider-go/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/Dynatrace/openfeature-provider-go.svg)](https://pkg.go.dev/github.com/Dynatrace/openfeature-provider-go)
[![Go Report Card](https://goreportcard.com/badge/github.com/Dynatrace/openfeature-provider-go)](https://goreportcard.com/report/github.com/Dynatrace/openfeature-provider-go)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

The official [Dynatrace](https://dynatrace.com) [OpenFeature](https://openfeature.dev) provider for Go server-side applications.

The provider evaluates flags in-process: on initialization it fetches your flag configuration from the Dynatrace CDN and keeps it up to date in the background, so evaluations are local and do not make a network call.

## Installation

```bash
go get github.com/Dynatrace/openfeature-provider-go
```

## Usage

```go
package main

import (
    "context"
    "fmt"
    "os"

    dynatrace "github.com/Dynatrace/openfeature-provider-go"
    "github.com/open-feature/go-sdk/openfeature"
)

func main() {
    provider, err := dynatrace.NewProvider(os.Getenv("DT_SDK_KEY"))
    if err != nil {
        panic(err)
    }

    openfeature.SetProviderAndWait(provider)

    client := openfeature.NewClient("my-app")
    enabled, _ := client.BooleanValue(
        context.Background(),
        "my-flag",
        false,
        openfeature.NewEvaluationContext("user-123", nil),
    )
    fmt.Println("flag value:", enabled)

    // On shutdown:
    openfeature.Shutdown()
}
```

Once the provider is registered, all flag evaluation goes through the OpenFeature API. See the
[OpenFeature Go SDK documentation](https://openfeature.dev/docs/reference/technologies/server/go/)
for evaluation contexts, hooks, events, and the rest of the SDK surface.

## Configuration

Pass options as variadic arguments to `NewProvider`:

```go
provider, err := dynatrace.NewProvider(
    sdkKey,
    dynatrace.WithConfigOrigin("https://cdn.eu.fm.dynatracelabs.com"),
    dynatrace.WithMetricsOrigin("https://metrics.eu.fm.dynatracelabs.com"),
)
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `WithConfigOrigin(origin)` | `string` | derived from SDK key | Override the flag configuration origin. |
| `WithMetricsOrigin(origin)` | `string` | derived from SDK key | Override the evaluation metrics ingest origin. |
| `WithSSEDisabled()` | none | SSE enabled | Never open the SSE change-notification stream; the provider only polls. |

### Environment variables

| Env var | Equivalent |
| --- | --- |
| `DT_FM_SDK_KEY` | `sdkKey` argument (pass `""` to use the env var) |
| `DT_FM_CONFIG_ORIGIN` | `WithConfigOrigin` |
| `DT_FM_METRICS_ORIGIN` | `WithMetricsOrigin` |
| `DT_FM_SSE_DISABLED` | `WithSSEDisabled` (`true` / `false`, case-insensitive) |

> **Note:** if `WithConfigOrigin` is set, carefully consider whether `WithMetricsOrigin` should be set too; an SDK proxy or custom host typically serves both.

Precedence: value set in code > env var > default. Empty values count as unset.

A runnable example lives in [`examples`](examples).

### Change notifications

The flag configuration can advertise an SSE stream. When it does, the provider opens it in the background and
fetches the configuration once it is connected. A notification on the stream carries no flags; it makes the
provider fetch the configuration from the CDN, one fetch at a time. Once a fetch succeeds, it polls every 10 minutes as a safety
net. It polls every 10 seconds instead while no stream is connected (none is advertised, SSE is disabled, or it
cannot be reached), and whenever a fetch fails or the configuration cannot be applied, even with the stream
connected. A stream that cannot be opened or that drops never fails the provider; it keeps being retried, and
every reconnect fetches the configuration once to catch up.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

### Running the e2e tests

The cross-provider Gherkin suite lives in the [`fm-provider-test-harness`](https://github.com/Dynatrace/fm-provider-test-harness) submodule and runs against its mock server via Testcontainers, so Docker must be running:

```bash
make e2e
```

Set `SKIP_HARNESS_UPDATE=1` to keep a local harness checkout, and `MOCKSERVER_IMAGE` to run against a locally built mock server image.

## License

Apache 2.0 — see [LICENSE](LICENSE).
