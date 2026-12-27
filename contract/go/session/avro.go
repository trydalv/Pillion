package session

import (
	"encoding/binary"
	"errors"
)

// Frame encodes the selected Confluent Avro payload-prefix format only.
// The registry ID is resolved by the sidecar from a trusted catalog.
func Frame(id uint32, datum []byte) ([]byte, error) {
	if datum == nil {
		if id != 0 {
			return nil, errors.New("tombstone with writer")
		}
		return nil, nil
	}
	if id == 0 || len(datum) > MaxEvent {
		return nil, errors.New("invalid datum or schema ID")
	}
	b := make([]byte, 5+len(datum))
	binary.BigEndian.PutUint32(b[1:5], id)
	copy(b[5:], datum)
	return b, nil
}

func Unframe(b []byte) (uint32, []byte, error) {
	if b == nil {
		return 0, nil, nil
	}
	if len(b) < 5 || len(b) > MaxEvent+5 || b[0] != 0 {
		return 0, nil, errors.New("invalid prefix")
	}
	id := binary.BigEndian.Uint32(b[1:5])
	if id == 0 {
		return 0, nil, errors.New("zero ID")
	}
	return id, b[5:], nil
}
