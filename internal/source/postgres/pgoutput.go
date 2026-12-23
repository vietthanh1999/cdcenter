package postgres

import (
	"bytes"
	"encoding/binary"
)

// Validate the protocol v1 layout before pglogrepl indexes variable-length
// fields or allocates tuple values using lengths supplied by the server.
func isValidPayload(data []byte) bool {
	if len(data) == 0 {
		return false
	}
	b := bytes.NewBuffer(data[1:])
	switch data[0] {
	case 'B':
		return b.Len() == 20
	case 'C':
		return b.Len() == 25
	case 'R':
		if len(b.Next(4)) != 4 || !readName(b) || !readName(b) {
			return false
		}
		header := b.Next(3)
		if len(header) != 3 || bytes.IndexByte([]byte("dnfi"), header[0]) < 0 {
			return false
		}
		for range binary.BigEndian.Uint16(header[1:]) {
			flags, err := b.ReadByte()
			if err != nil || flags > 1 || !readName(b) || len(b.Next(8)) != 8 {
				return false
			}
		}
	case 'I', 'U', 'D':
		if len(b.Next(4)) != 4 {
			return false
		}
		kind, err := b.ReadByte()
		if err != nil {
			return false
		}
		if data[0] != 'I' && (kind == 'K' || kind == 'O') {
			if !readTuple(b, true) {
				return false
			}
			if data[0] == 'D' {
				return b.Len() == 0
			}
			kind, _ = b.ReadByte()
		}
		if data[0] == 'D' || kind != 'N' || !readTuple(b, data[0] == 'U') {
			return false
		}
	case 'T':
		h := b.Next(5)
		if len(h) != 5 || h[4] > 3 || b.Len() == 0 || b.Len()%4 != 0 {
			return false
		}
		return uint64(binary.BigEndian.Uint32(h)) == uint64(b.Len()/4)
	case 'Y':
		if len(b.Next(4)) != 4 || !readName(b) || !readName(b) {
			return false
		}
	case 'O':
		if len(b.Next(8)) != 8 || !readName(b) {
			return false
		}
	default:
		return false
	}
	return b.Len() == 0
}

func readName(b *bytes.Buffer) bool {
	end := bytes.IndexByte(b.Bytes(), 0)
	if end <= 0 {
		return false
	}
	b.Next(end + 1)
	return true
}

func readTuple(b *bytes.Buffer, allowToast bool) bool {
	count := b.Next(2)
	if len(count) != 2 {
		return false
	}
	for range binary.BigEndian.Uint16(count) {
		kind, err := b.ReadByte()
		if err != nil {
			return false
		}
		switch kind {
		case 'n':
		case 'u':
			if !allowToast {
				return false
			}
		case 't', 'b':
			size := b.Next(4)
			if len(size) != 4 {
				return false
			}
			length := binary.BigEndian.Uint32(size)
			if uint64(length) > uint64(b.Len()) {
				return false
			}
			b.Next(int(length))
		default:
			return false
		}
	}
	return true
}
