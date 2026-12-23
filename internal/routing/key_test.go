package routing_test

import (
	"testing"

	"github.com/vietthanh1999/cdconnector/internal/routing"
)

func TestResolveKey(t *testing.T) {
	for _, id := range []string{"1001", "001001", "  ĐH-001001  ", "A\u0301", "Á"} {
		key, err := routing.ResolveKey(id)
		if err != nil || string(key) != id {
			t.Errorf("ResolveKey(%q) = %q, %v", id, key, err)
		}
	}
	for _, id := range []string{"", " \t\n", "\u2003", "\xff"} {
		if key, err := routing.ResolveKey(id); err == nil || key != nil {
			t.Errorf("accepted %q as %q", id, key)
		}
	}
}
