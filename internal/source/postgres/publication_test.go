package postgres

import (
	"strings"
	"testing"
)

func TestPublicationNames(t *testing.T) {
	for _, tc := range []struct{ name, table string }{
		{"", "public.events"},
		{"bad\x00name", "public.events"},
		{strings.Repeat("é", 32), "public.events"},
		{"pub", "events"},
		{"pub", ".events"},
		{"pub", "public."},
		{"pub", "a.b.c"},
		{"pub", "public." + strings.Repeat("x", 64)},
	} {
		if err := (&Connections{}).EnsurePublication(t.Context(), tc.name, tc.table); err == nil {
			t.Errorf("accepted invalid publication %q or table %q", tc.name, tc.table)
		}
	}
}
