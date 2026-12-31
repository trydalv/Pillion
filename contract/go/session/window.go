// Package session models one serialized subscription state machine. The owner
// must serialize dispatch, results, deadline expiry and ownership changes.
package session

import (
	"encoding/binary"
	"errors"
)

var (
	ErrLimit    = errors.New("invalid window or event size")
	ErrPaused   = errors.New("insufficient capacity")
	ErrDraining = errors.New("draining")
)

const (
	MaxRecords = 8192
	MaxBytes   = 16 << 20
	MaxEvent   = 1 << 20
	MaxFrame   = 4 << 20
	MaxBatch   = 1024
)

type Window struct {
	id          [16]byte
	next        uint64
	records     uint32
	bytes, used uint64
	pending     map[string]uint64
	draining    bool
}

func New(id [16]byte) *Window {
	return &Window{id: id, pending: make(map[string]uint64)}
}

// Set replaces both limits. Never cancel previously dispatched records.
func (w *Window) Set(records uint32, bytes uint64) error {
	if w.draining {
		return ErrDraining
	}
	if records > MaxRecords || bytes > MaxBytes {
		return ErrLimit
	}
	w.records, w.bytes = records, bytes
	return nil
}

func (w *Window) Issue(size uint64) (string, error) {
	if w.draining {
		return "", ErrDraining
	}
	if size == 0 || size > MaxEvent {
		return "", ErrLimit
	}
	if w.records == 0 || w.bytes == 0 {
		return "", ErrPaused
	}
	if size > w.bytes {
		return "", ErrLimit
	}
	if len(w.pending) >= int(w.records) || w.used+size > w.bytes {
		return "", ErrPaused
	}
	w.next++
	var token [24]byte
	copy(token[:], w.id[:])
	binary.BigEndian.PutUint64(token[16:], w.next)
	key := string(token[:])
	w.pending[key] = size
	w.used += size
	return key, nil
}

// Release is also used for invalidation. Only the caller knows if a terminal
// result is a success that should advance processing progress.
func (w *Window) Release(token string) bool {
	size, ok := w.pending[token]
	if !ok {
		return false
	}
	delete(w.pending, token)
	w.used -= size
	return true
}

func (w *Window) Drain()         { w.draining = true }
func (w *Window) Draining() bool { return w.draining }
func (w *Window) Drained() bool  { return w.draining && len(w.pending) == 0 }

func (w *Window) Invalidate() {
	clear(w.pending)
	w.used = 0
}
