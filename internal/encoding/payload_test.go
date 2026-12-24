package encoding

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestDecodePayloadValue(t *testing.T) {
	for _, input := range []string{`{"items":[{"id":1,"id":2}]}`, `{"nested":{"id":null,"\u0069d":3}}`} {
		if _, err := decodePayloadValue(json.NewDecoder(strings.NewReader(input))); !errors.Is(err, errIncompatible) {
			t.Errorf("duplicate in %s: %v", input, err)
		}
	}
	decoder := json.NewDecoder(strings.NewReader(`[{"id":9007199254740993},{"id":null}]`))
	decoder.UseNumber()
	got, err := decodePayloadValue(decoder)
	want := []any{map[string]any{"id": json.Number("9007199254740993")}, map[string]any{"id": nil}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, %v", got, err)
	}
}
