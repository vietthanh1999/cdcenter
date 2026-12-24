package outbox

import (
	"bytes"
	"encoding/json"
	"strconv"
	"unicode/utf8"
)

// encoding/json replaces unpaired surrogate escapes with U+FFFD. Reject them
// before decoding so distinct payloads and header keys cannot silently merge.
func isValidJSONValue(raw []byte) bool {
	if !utf8.Valid(raw) || !json.Valid(raw) {
		return false
	}
	// Syntax is valid, so every escape is complete and \u has four hex digits.
	for {
		i := bytes.IndexByte(raw, '\\')
		if i < 0 {
			return true
		}
		raw = raw[i+1:]
		if raw[0] != 'u' {
			raw = raw[1:]
			continue
		}
		unit, _ := strconv.ParseUint(string(raw[1:5]), 16, 16)
		raw = raw[5:]
		if unit < 0xd800 || unit > 0xdfff {
			continue
		}
		if unit >= 0xdc00 || len(raw) < 6 || !bytes.HasPrefix(raw, []byte(`\u`)) {
			return false
		}
		low, _ := strconv.ParseUint(string(raw[2:6]), 16, 16)
		if low < 0xdc00 || low > 0xdfff {
			return false
		}
		raw = raw[6:]
	}
}
