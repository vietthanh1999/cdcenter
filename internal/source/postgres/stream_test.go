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
	binary.BigEndian.PutUint64(data[1:], 500)
	for _, flag := range []byte{0, 1} {
		data[17] = flag
		frame, keepalive, err := parseFrame(data)
		if frame != nil || err != nil || keepalive == nil || keepalive.ReplyRequested != (flag == 1) || keepalive.ServerWALEnd != 500 {
			t.Fatalf("flag %d: frame %v, keepalive %v, error %v", flag, frame, keepalive, err)
		}
	}
}

func TestParseWALPreservesPayload(t *testing.T) {
	data := make([]byte, 26)
	data[0] = 'w'
	binary.BigEndian.PutUint64(data[1:], 10)
	binary.BigEndian.PutUint64(data[9:], 20)
	data[25] = 'I'
	frame, keepalive, err := parseFrame(data)
	data[25] = 0
	if err != nil || keepalive != nil || frame == nil || frame.WALStart != 10 || frame.ServerWALEnd != 20 || string(frame.WALData) != "I" {
		t.Fatalf("unexpected WAL frame %v, keepalive %v, error %v", frame, keepalive, err)
	}
}

func TestInvalidStreamFrames(t *testing.T) {
	for _, data := range [][]byte{nil, {'?'}, {'k'}, {'w'}, append([]byte{'w'}, make([]byte, 24)...)} {
		if frame, keepalive, err := parseFrame(data); err == nil || keepalive != nil || frame != nil {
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
