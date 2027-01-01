package main

import (
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestSilentConnection(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0") // accepts connections but never answers
	check(t, err)
	defer l.Close()
	address := l.Addr().String()
	b := newBrokers(nil)
	first, err := b.Dial(t.Context(), "tcp", address)
	check(t, err)
	defer first.Close()
	second, err := b.Dial(t.Context(), "tcp", address)
	check(t, err)
	defer second.Close()
	// Closing one client must not make the others avoid a healthy broker.
	check(t, first.SetDeadline(time.Now()))
	if _, err := first.Read(make([]byte, 1)); err == nil || b.isSilent(address) {
		t.Fatalf("a cancelled request counts as silence: %v", err)
	}
	check(t, first.SetReadDeadline(time.Now().Add(20*time.Millisecond)))
	if _, err := first.Read(make([]byte, 1)); err == nil {
		t.Fatal("expected no answer")
	}
	if _, err := b.Dial(t.Context(), "tcp", address); err == nil || !strings.Contains(err.Error(), "did not answer") {
		t.Fatalf("connected to a silent broker: %v", err)
	}
	if _, err := second.Write([]byte("x")); err == nil {
		t.Fatal("wrote to a silent broker")
	}
	b.mu.Lock()
	b.silent[address] = time.Now() // five seconds later
	b.mu.Unlock()
	third, err := b.Dial(t.Context(), "tcp", address)
	check(t, err)
	third.Close()

	// A broker that refuses the connection may be back at any moment.
	check(t, l.Close())
	if _, err := b.Dial(t.Context(), "tcp", address); err == nil {
		t.Fatal("expected a refused connection")
	}
	if b.isSilent(address) {
		t.Fatal("a refused connection counts as silence")
	}
}

func TestBrokerCertificate(t *testing.T) {
	server := httptest.NewTLSServer(nil)
	defer server.Close()
	_, port, err := net.SplitHostPort(server.Listener.Addr().String())
	check(t, err)
	trusted := x509.NewCertPool()
	trusted.AddCert(server.Certificate())
	config := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: trusted}
	conn, err := newBrokers(config).Dial(t.Context(), "tcp", "127.0.0.1:"+port)
	check(t, err)
	conn.Close()
	// The certificate is for another name.
	if _, err := newBrokers(config).Dial(t.Context(), "tcp", "localhost:"+port); err == nil {
		t.Fatal("accepted a certificate for another name")
	}
	if _, err := newBrokers(&tls.Config{MinVersion: tls.VersionTLS12}).Dial(t.Context(), "tcp", "127.0.0.1:"+port); err == nil {
		t.Fatal("accepted an unknown certificate")
	}
}

// One of three brokers stops answering. Started by the simulator.
func TestSilentBroker(t *testing.T) {
	seeds := os.Getenv("SILENT_SIMULATOR")
	if seeds == "" {
		t.Skip("requires engine/simulator")
	}
	var group sync.WaitGroup
	for range 10 {
		group.Go(func() {
			producer, err := newProducer([]kgo.Opt{kgo.SeedBrokers(strings.Split(seeds, ",")...), kgo.Dialer(newBrokers(nil).Dial)})
			if err != nil {
				t.Error(err)
				return
			}
			defer producer.Close()
			var longest time.Duration
			for began := time.Now(); time.Since(began) < 20*time.Second; time.Sleep(50 * time.Millisecond) {
				sent := time.Now()
				if err := producer.ProduceSync(t.Context(), &kgo.Record{Topic: "silent", Value: []byte("synthetic")}).FirstErr(); err != nil {
					t.Error(err)
					return
				}
				longest = max(longest, time.Since(sent))
			}
			// Eight seconds without an answer, then the next broker.
			if longest < 7*time.Second || longest > 11*time.Second {
				t.Errorf("the longest wait was %v", longest)
			}
			t.Logf("SILENT_OK longest=%v", longest)
		})
	}
	group.Wait()
}
