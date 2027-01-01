package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	// Includes the TLS handshake.
	brokerDialTimeout = 5 * time.Second
	silentFor         = 5 * time.Second
)

// The client knows how to go on after a refused connection, so this looks like one.
func errSilent(operation string) error {
	refused := &net.OpError{Op: operation, Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}
	return fmt.Errorf("the broker did not answer a moment ago: %w", refused)
}

// brokers opens the connections to Kafka and remembers which brokers stopped
// answering. The Kafka client asks any broker for a new leader, also the one that
// just failed to answer, and would wait for it again. Here that fails at once, so
// that the client moves on to the next broker. All clients of a sidecar share it.
type brokers struct {
	dial   func(context.Context, string, string) (net.Conn, error)
	mu     sync.Mutex
	silent map[string]time.Time
}

func newBrokers(config *tls.Config) *brokers {
	plain := &net.Dialer{Timeout: brokerDialTimeout}
	b := &brokers{dial: plain.DialContext, silent: map[string]time.Time{}}
	if config != nil {
		b.dial = (&tls.Dialer{NetDialer: plain, Config: config}).DialContext
	}
	return b
}

func (b *brokers) Dial(ctx context.Context, network, address string) (net.Conn, error) {
	if b.isSilent(address) {
		return nil, errSilent("dial")
	}
	conn, err := b.dial(ctx, network, address)
	if err != nil {
		if ctx.Err() == nil {
			b.note(address, err)
		}
		return nil, err
	}
	return &brokerConn{Conn: conn, brokers: b, address: address}, nil
}

func (b *brokers) isSilent(address string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	until, ok := b.silent[address]
	if ok && !time.Now().Before(until) {
		delete(b.silent, address)
		return false
	}
	return ok
}

// Only a missing answer counts. A refused or closed connection fails fast anyway.
func (b *brokers) note(address string, err error) {
	var timeout net.Error
	if !errors.As(err, &timeout) || !timeout.Timeout() {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.silent[address] = time.Now().Add(silentFor)
}

type brokerConn struct {
	net.Conn
	brokers   *brokers
	address   string
	cancelled atomic.Bool
}

// The client sets a deadline for every answer it waits for. To cancel a request or
// close, it sets one that has already passed. That says nothing about the broker.
func (c *brokerConn) deadline(t time.Time) {
	if !t.IsZero() {
		c.cancelled.Store(!t.After(time.Now()))
	}
}

func (c *brokerConn) SetDeadline(t time.Time) error {
	c.deadline(t)
	return c.Conn.SetDeadline(t)
}

func (c *brokerConn) SetReadDeadline(t time.Time) error {
	c.deadline(t)
	return c.Conn.SetReadDeadline(t)
}

func (c *brokerConn) SetWriteDeadline(t time.Time) error {
	c.deadline(t)
	return c.Conn.SetWriteDeadline(t)
}

func (c *brokerConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if err != nil && !c.cancelled.Load() {
		c.brokers.note(c.address, err)
	}
	return n, err
}

func (c *brokerConn) Write(p []byte) (int, error) {
	if c.brokers.isSilent(c.address) {
		return 0, errSilent("write")
	}
	n, err := c.Conn.Write(p)
	if err != nil && !c.cancelled.Load() {
		c.brokers.note(c.address, err)
	}
	return n, err
}
