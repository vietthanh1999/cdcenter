package postgres

import (
	"context"
	"encoding/binary"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestParseKeepalive(t *testing.T) {
	data := make([]byte, 18)
	data[0] = 'k'
	for _, flag := range []byte{0, 1} {
		data[17] = flag
		frame, reply, err := parseFrame(data)
		if frame != nil || reply != (flag == 1) || err != nil {
			t.Fatalf("flag %d: frame %v, reply %v, error %v", flag, frame, reply, err)
		}
	}
}

func TestParseWALPreservesPayload(t *testing.T) {
	data := make([]byte, 26)
	data[0] = 'w'
	binary.BigEndian.PutUint64(data[1:], 10)
	binary.BigEndian.PutUint64(data[9:], 20)
	data[25] = 'I'
	frame, reply, err := parseFrame(data)
	data[25] = 0
	if err != nil || reply || frame == nil || frame.WALStart != 10 || frame.ServerWALEnd != 20 || string(frame.WALData) != "I" {
		t.Fatalf("unexpected WAL frame %v, reply %v, error %v", frame, reply, err)
	}
}

func TestInvalidStreamFrames(t *testing.T) {
	for _, data := range [][]byte{nil, {'?'}, {'k'}, {'w'}, append([]byte{'w'}, make([]byte, 24)...)} {
		if frame, reply, err := parseFrame(data); err == nil || reply || frame != nil {
			t.Errorf("accepted invalid frame %x", data)
		}
	}
}

func TestStreamError(t *testing.T) {
	cause := &pgconn.PgError{Code: "42704", Message: "sensitive"}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err := formatStreamError(ctx, "start", cause)
	if !strings.Contains(err.Error(), "42704") || strings.Contains(err.Error(), "sensitive") {
		t.Fatal(err)
	}
	cancel()
	if err := formatStreamError(ctx, "receive", cause); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
