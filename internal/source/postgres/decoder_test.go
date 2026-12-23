package postgres

import (
	"strings"
	"testing"

	"github.com/jackc/pglogrepl"
)

// Protocol v1 fixtures use relation 7, transaction 42, commit LSN 16 and end LSN 24.
const (
	beginFrame    = "B" + "\x00\x00\x00\x00\x00\x00\x00\x10" + "\x00\x00\x00\x00\x00\x00\x00\x01" + "\x00\x00\x00\x2a"
	commitFrame   = "C\x00" + "\x00\x00\x00\x00\x00\x00\x00\x10" + "\x00\x00\x00\x00\x00\x00\x00\x18" + "\x00\x00\x00\x00\x00\x00\x00\x01"
	relationID    = "\x00\x00\x00\x07"
	relationFrame = "R" + relationID + "public\x00outbox\x00d\x00\x02" +
		"\x01id\x00\x00\x00\x00\x19\xff\xff\xff\xff" +
		"\x00value\x00\x00\x00\x00\x19\xff\xff\xff\xff"
	tupleFrame  = "\x00\x02t\x00\x00\x00\x01An"
	insertFrame = "I" + relationID + "N" + tupleFrame
)

func fixtureDecoder() *decoder {
	return &decoder{schema: "public", table: "outbox", relations: make(map[uint32]relationShape)}
}

func mustDecode(t *testing.T, d *decoder, frame string) pglogrepl.Message {
	t.Helper()
	m, err := d.decode([]byte(frame))
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestDecodeTransaction(t *testing.T) {
	d := fixtureDecoder()
	b := mustDecode(t, d, beginFrame).(*pglogrepl.BeginMessage)
	r := mustDecode(t, d, relationFrame).(*pglogrepl.RelationMessage)
	if b.Xid != 42 || b.FinalLSN != 16 || r.RelationID != 7 || r.Columns[0].Name != "id" || r.Columns[1].DataType != 25 {
		t.Fatal("incorrect metadata")
	}
	for _, id := range []string{"A", "B"} {
		m := mustDecode(t, d, strings.Replace(insertFrame, "A", id, 1)).(*pglogrepl.InsertMessage)
		if m.RelationID != 7 || string(m.Tuple.Columns[0].Data) != id || m.Tuple.Columns[1].DataType != 'n' {
			t.Fatal("incorrect tuple")
		}
	}
	c := mustDecode(t, d, commitFrame).(*pglogrepl.CommitMessage)
	if c.CommitLSN != 16 || c.TransactionEndLSN != 24 || !c.CommitTime.Equal(b.CommitTime) {
		t.Fatal("incorrect commit metadata")
	}
	mustDecode(t, d, beginFrame)
	if mustDecode(t, d, insertFrame) == nil {
		t.Fatal("lost relation across commit")
	}
}

func TestDecodeFiltersNonOutboxChanges(t *testing.T) {
	d := fixtureDecoder()
	mustDecode(t, d, beginFrame)
	mustDecode(t, d, relationFrame)
	for _, frame := range []string{
		"U" + relationID + "N" + tupleFrame,
		"D" + relationID + "K" + tupleFrame,
		"T\x00\x00\x00\x01\x00" + relationID,
		strings.Replace(relationFrame, "public", "other", 1), insertFrame,
		strings.Replace(relationFrame, "outbox", "orders", 1), insertFrame,
	} {
		if mustDecode(t, d, frame) != nil {
			t.Fatalf("forwarded %c", frame[0])
		}
	}
	mustDecode(t, d, relationFrame)
	if mustDecode(t, d, insertFrame) == nil {
		t.Fatal("ignored refreshed relation")
	}
}

func TestDecodeRejectsMalformedMessages(t *testing.T) {
	for _, frame := range []string{beginFrame, relationFrame, insertFrame, commitFrame} {
		for i := 0; i < len(frame); i++ {
			if validPayload([]byte(frame[:i])) {
				t.Fatalf("accepted %c truncated at %d", frame[0], i)
			}
		}
		if validPayload([]byte(frame + "x")) {
			t.Fatalf("accepted trailing bytes on %c", frame[0])
		}
	}
	d := fixtureDecoder()
	if _, err := d.decode([]byte(commitFrame)); err == nil {
		t.Fatal("commit outside transaction")
	}
	mustDecode(t, d, beginFrame)
	if _, err := d.decode([]byte(insertFrame)); err == nil {
		t.Fatal("insert without metadata")
	}
	mustDecode(t, d, relationFrame)
	for _, frame := range []string{"", "?", beginFrame, "I" + relationID + "N\x00\x01n",
		"I" + relationID + "N\x00\x02t\xff\xff\xff\xff",
		"I" + relationID + "N\x00\x02n?", "U", "T", "D",
		strings.Replace(commitFrame, "\x18", "\x0f", 1), strings.Replace(commitFrame, "\x10", "\x11", 1)} {
		if m, err := d.decode([]byte(frame)); err == nil || m != nil || d.final != 16 {
			t.Fatalf("invalid input changed transaction: %x", frame)
		}
	}
}

func FuzzDecode(f *testing.F) {
	for _, frame := range []string{beginFrame, relationFrame, insertFrame, commitFrame} {
		f.Add([]byte(frame))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		d := fixtureDecoder()
		if len(data) > 0 && data[0] != 'B' {
			mustDecode(t, d, beginFrame)
		}
		_, _ = d.decode(data)
	})
}
