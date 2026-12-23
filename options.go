package dynatrace

import (
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"regexp"
	"strings"
)

const metricsPath = "/v1/metrics"

const (
	envSDKKey        = "DT_FM_SDK_KEY"
	envConfigOrigin  = "DT_FM_CONFIG_ORIGIN"
	envMetricsOrigin = "DT_FM_METRICS_ORIGIN"
	envSSEDisabled   = "DT_FM_SSE_DISABLED"
)

var keyPattern = regexp.MustCompile(
	`^(dt[0-9]{2})\.(server)_([a-z]{2,})_([a-zA-Z0-9]{10,})\.([a-fA-F0-9]{32,})_([a-f0-9]{10,})$`,
)

// providerConfig holds validated configuration derived from the SDK key.
type providerConfig struct {
	sdkKey     string
	cdnURL     string
	metricsURL string
}

func (c providerConfig) publicKey() string {
	return publicKeySegment(c.sdkKey)
}

// parseSDKKey validates the key and derives the CDN and metrics URLs.
// configOrigin and metricsOrigin may be empty (derive from key) or an origin override
// (scheme, host, optional port; no path).
func parseSDKKey(key string, configOrigin string, metricsOrigin string) (providerConfig, error) {
	key = strings.TrimSpace(key)
	if key == "" {
		return providerConfig{}, errors.New("sdk key must not be blank")
	}
	configOrigin = strings.TrimSpace(configOrigin)
	var origin string
	if configOrigin != "" {
		var err error
		origin, err = normalizeOrigin(configOrigin, "config origin")
		if err != nil {
			return providerConfig{}, err
		}
	}
	m := keyPattern.FindStringSubmatch(key)
	if m == nil {
		return providerConfig{}, invalidKeyFormatError(key)
	}
	geo := m[3]
	platform := m[2]

	var cdnURL string
	if origin != "" {
		cdnURL = origin + "/" + platform + "/" + key + ".json"
	} else {
		cdnURL = "https://cdn." + geo + ".fm.dynatrace.com/" + platform + "/" + key + ".json"
	}

	metricsURL, err := resolveMetricsURL(geo, metricsOrigin)
	if err != nil {
		return providerConfig{}, err
	}

	return providerConfig{sdkKey: key, cdnURL: cdnURL, metricsURL: metricsURL}, nil
}

// resolveConfig applies code > env > default precedence to each option, then validates
// the result with parseSDKKey. Values from env are validated first so errors name the env var.
func resolveConfig(sdkKey, configOrigin, metricsOrigin string, lookupEnv func(string) (string, bool)) (providerConfig, error) {
	sdkKey, keyFromEnv := resolveOption(sdkKey, envSDKKey, lookupEnv)
	if sdkKey == "" {
		return providerConfig{}, fmt.Errorf("sdk key is required; pass sdkKey or set %s", envSDKKey)
	}
	if keyFromEnv && !keyPattern.MatchString(sdkKey) {
		return providerConfig{}, fmt.Errorf("%s: %w", envSDKKey, invalidKeyFormatError(sdkKey))
	}
	configOrigin, err := resolveOriginOption(configOrigin, envConfigOrigin, "config origin", lookupEnv)
	if err != nil {
		return providerConfig{}, err
	}
	metricsOrigin, err = resolveOriginOption(metricsOrigin, envMetricsOrigin, "metrics origin", lookupEnv)
	if err != nil {
		return providerConfig{}, err
	}
	return parseSDKKey(sdkKey, configOrigin, metricsOrigin)
}

// resolveOption returns the trimmed code value if set, otherwise the trimmed env value.
// The bool reports whether the value came from env.
func resolveOption(code, envVar string, lookupEnv func(string) (string, bool)) (string, bool) {
	if code = strings.TrimSpace(code); code != "" {
		return code, false
	}
	if v, ok := lookupEnv(envVar); ok {
		if v = strings.TrimSpace(v); v != "" {
			return v, true
		}
	}
	return "", false
}

// resolveSSEDisabled applies code > env > default. Only "true" (any case) in the env var disables SSE; a value
// that is neither true nor false is ignored with a warning (provider-env-config RFC).
func resolveSSEDisabled(disabledInCode bool, lookupEnv func(string) (string, bool)) bool {
	if disabledInCode {
		return true
	}
	v, _ := resolveOption("", envSSEDisabled, lookupEnv)
	switch {
	case strings.EqualFold(v, "true"):
		return true
	case v != "" && !strings.EqualFold(v, "false"):
		slog.Warn("ignoring invalid env value; expected true or false", "env", envSSEDisabled, "value", v)
	}
	return false
}

func resolveOriginOption(code, envVar, field string, lookupEnv func(string) (string, bool)) (string, error) {
	origin, fromEnv := resolveOption(code, envVar, lookupEnv)
	if fromEnv {
		if _, err := normalizeOrigin(origin, field+" ("+envVar+")"); err != nil {
			return "", err
		}
	}
	return origin, nil
}

func invalidKeyFormatError(key string) error {
	return fmt.Errorf(
		"invalid sdk key format (public: %q); expected dt{NN}.server_{geo}_{rand}.{secret}_{sha}",
		publicKeySegment(key),
	)
}

func resolveMetricsURL(geo string, metricsOrigin string) (string, error) {
	metricsOrigin = strings.TrimSpace(metricsOrigin)
	if metricsOrigin == "" {
		return "https://metrics." + geo + ".fm.dynatrace.com" + metricsPath, nil
	}
	origin, err := normalizeOrigin(metricsOrigin, "metrics origin")
	if err != nil {
		return "", err
	}
	return origin + metricsPath, nil
}

// normalizeOrigin validates that value is a bare origin and returns it in
// canonical form. An origin is a scheme, host, and optional port; nothing else.
// Rebuilding from the parsed parts (rather than trimming the raw string) keeps a
// query or fragment from silently corrupting appended path segments, which
// would surface only as a 404 on the first request.
func normalizeOrigin(value, field string) (string, error) {
	u, err := url.Parse(value)
	if err != nil {
		return "", fmt.Errorf("%s is not a valid URL", field)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", fmt.Errorf("%s must use http or https", field)
	}
	if u.Hostname() == "" {
		return "", fmt.Errorf("%s must include a host", field)
	}
	if u.Path != "" && u.Path != "/" {
		return "", fmt.Errorf("%s must not include a path", field)
	}
	if u.RawQuery != "" || u.ForceQuery {
		return "", fmt.Errorf("%s must not include a query string", field)
	}
	if u.Fragment != "" {
		return "", fmt.Errorf("%s must not include a fragment", field)
	}
	if u.User != nil {
		return "", fmt.Errorf("%s must not include user info", field)
	}
	// u.Host (not Hostname()+Port()) keeps the IPv6 brackets Hostname() strips; user info is already rejected, so Host is just host[:port]
	return scheme + "://" + strings.ToLower(u.Host), nil
}

func publicKeySegment(key string) string {
	// only trust the structure with exactly two dots; otherwise redact entirely to avoid leaking an unknown private segment
	if strings.Count(key, ".") != 2 || strings.HasPrefix(key, ".") {
		return "<redacted>"
	}
	return key[:strings.LastIndex(key, ".")]
}
