package postgres

import (
	"strings"
	"testing"
)

func TestSlotNames(t *testing.T) {
	for _, name := range []string{"", "bad name", "Mixed", "abc;", "name\n", strings.Repeat("a", 64)} {
		if _, err := (&Connections{}).EnsureSlot(t.Context(), name); err == nil {
			t.Errorf("accepted %q", name)
		}
	}
	for _, name := range []string{"1_slot", strings.Repeat("a", 63)} {
		if !slotName.MatchString(name) {
			t.Errorf("rejected %q", name)
		}
	}
}

func TestSlotPositionValidation(t *testing.T) {
	valid := slotState{kind: "logical", plugin: "pgoutput", sameDatabase: true,
		wal: "extended", hasRestart: true, confirmed: "0/FE"}
	if got, err := valid.resolvePosition(); got != 254 || err != nil {
		t.Fatalf("position %s, error %v", got, err)
	}
	for _, tc := range []struct {
		name   string
		change func(*slotState)
		want   string
	}{
		{"plugin", func(s *slotState) { s.plugin = "test_decoding" }, "pgoutput"},
		{"database", func(s *slotState) { s.sameDatabase = false }, "another database"},
		{"temporary", func(s *slotState) { s.temporary = true }, "persistent"},
		{"standby", func(s *slotState) { s.synced = true }, "primary"},
		{"invalidated", func(s *slotState) { s.invalid = true }, "invalid"},
		{"missing restart", func(s *slotState) { s.hasRestart = false }, "WAL"},
		{"lost", func(s *slotState) { s.wal = "lost" }, "WAL"},
		{"unreserved", func(s *slotState) { s.wal = "unreserved" }, "WAL"},
		{"unknown", func(s *slotState) { s.wal = "" }, "WAL"},
		{"missing progress", func(s *slotState) { s.confirmed = "" }, "confirmed_flush_lsn"},
		{"zero", func(s *slotState) { s.confirmed = "0/0" }, "confirmed_flush_lsn"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := valid
			tc.change(&s)
			if got, err := s.resolvePosition(); got != 0 || err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("position %s, expected %q error, got %v", got, tc.want, err)
			}
		})
	}
}
