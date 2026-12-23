package routing

import (
	"errors"
	"strings"
	"unicode/utf8"
)

// ResolveKey preserves the mapped aggregate ID byte for byte. Whitespace
// matters for partitioning even though an entirely blank ID is invalid.
func ResolveKey(aggregateID string) ([]byte, error) {
	if strings.TrimSpace(aggregateID) == "" || !utf8.ValidString(aggregateID) {
		return nil, errors.New("outbox.aggregate_id: expected nonblank UTF-8 text")
	}
	return []byte(aggregateID), nil
}
