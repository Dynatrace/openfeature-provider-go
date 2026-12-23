package internal

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestParseSSEMessage_Accepts(t *testing.T) {
	tests := []struct {
		name    string
		payload string
		want    SSEMessage
	}{
		{"flat", `{"type":"refetchConfig","etag":"\"v2\"","lastModified":1704153600}`,
			SSEMessage{Type: "refetchConfig", LastModified: 1704153600, HasLastModified: true}},
		{"ably envelope", `{"data":"{\"type\":\"refetchConfig\",\"lastModified\":1704153600}","name":"x"}`,
			SSEMessage{Type: "refetchConfig", LastModified: 1704153600, HasLastModified: true}},
		{"non-string data is read as flat", `{"type":"refetchConfig","data":{"type":"other"}}`,
			SSEMessage{Type: "refetchConfig"}},
		{"null data is read as flat", `{"type":"refetchConfig","data":null}`, SSEMessage{Type: "refetchConfig"}},
		{"unknown type parses", `{"type":"unknownType"}`, SSEMessage{Type: "unknownType"}},
		{"no lastModified", `{"type":"refetchConfig"}`, SSEMessage{Type: "refetchConfig"}},
		{"quoted lastModified is unknown", `{"type":"refetchConfig","lastModified":"1704153600"}`,
			SSEMessage{Type: "refetchConfig"}},
		{"fractional lastModified is unknown", `{"type":"refetchConfig","lastModified":1.5}`,
			SSEMessage{Type: "refetchConfig"}},
		{"boolean lastModified is unknown", `{"type":"refetchConfig","lastModified":true}`,
			SSEMessage{Type: "refetchConfig"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := ParseSSEMessage(tt.payload)
			assert.True(t, ok)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestParseSSEMessage_Rejects(t *testing.T) {
	for name, payload := range map[string]string{
		"empty":                  ``,
		"blank":                  `   `,
		"null":                   `null`,
		"not json":               `not-json`,
		"empty object":           `{}`,
		"array":                  `[{"type":"refetchConfig"}]`,
		"string":                 `"refetchConfig"`,
		"missing type":           `{"lastModified":1704153600}`,
		"blank type":             `{"type":"  "}`,
		"non-string type":        `{"type":1}`,
		"envelope data not json": `{"data":"not-json"}`,
		"envelope data not obj":  `{"data":"[1]"}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, ok := ParseSSEMessage(payload)
			assert.False(t, ok)
		})
	}
}
