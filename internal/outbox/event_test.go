package outbox

import (
	"reflect"
	"testing"
)

func TestParseHeaders(t *testing.T) {
	if h, err := ParseHeaders(nil); h != nil || err != nil {
		t.Fatalf("SQL null: %v, %v", h, err)
	}
	got, err := ParseHeaders([]byte("{\"correlation_id\":\"checkout-42\", \"empty\":\"\"}"))
	if err != nil || !reflect.DeepEqual(got, map[string]string{"correlation_id": "checkout-42", "empty": ""}) {
		t.Fatalf("headers %v, error %v", got, err)
	}
	for _, raw := range []string{"", "null", "[]", "{}{}", "{\"a\":null}", "{\"a\":2}", "{\"a\":{}}", "{\" \":\"x\"}", "{\"a\":\"1\",\"a\":\"2\"}"} {
		if _, err := ParseHeaders([]byte(raw)); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
}
