package internal

import (
	"bytes"
	"encoding/json"
	"strings"
)

// SSETypeRefetchConfig announces a config change; the provider fetches it from the CDN.
const SSETypeRefetchConfig = "refetchConfig"

// SSEMessage is a parsed change notification. It carries no flag data.
type SSEMessage struct {
	Type string
	// LastModified is the announced config time in epoch seconds, valid only if HasLastModified
	LastModified    int64
	HasLastModified bool
}

// ParseSSEMessage reads a flat message or an Ably envelope, whose "data" string holds the message. It reports
// false for anything without a non-blank string type. A malformed lastModified leaves it unknown.
func ParseSSEMessage(data string) (SSEMessage, bool) {
	fields, ok := decodeObject([]byte(data))
	if !ok {
		return SSEMessage{}, false
	}
	// a pointer, because null decodes into a string without error and is not an envelope
	var envelope *string
	if raw, found := fields["data"]; found && json.Unmarshal(raw, &envelope) == nil && envelope != nil {
		if fields, ok = decodeObject([]byte(*envelope)); !ok {
			return SSEMessage{}, false
		}
	}

	var msg SSEMessage
	if err := json.Unmarshal(fields["type"], &msg.Type); err != nil || strings.TrimSpace(msg.Type) == "" {
		return SSEMessage{}, false
	}
	if raw, found := fields["lastModified"]; found {
		// decoded as any, because a json.Number target would also accept a quoted number
		var v any
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		if dec.Decode(&v) == nil {
			if n, isNumber := v.(json.Number); isNumber {
				if i, err := n.Int64(); err == nil {
					msg.LastModified, msg.HasLastModified = i, true
				}
			}
		}
	}
	return msg, true
}

func decodeObject(raw []byte) (map[string]json.RawMessage, bool) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || fields == nil {
		return nil, false
	}
	return fields, true
}
