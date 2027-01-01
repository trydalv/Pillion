package main

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Publishing goes on soon after another broker has taken over. Started by the simulator.
func TestNewLeader(t *testing.T) {
	broker := os.Getenv("LEADER_CHANGE_SIMULATOR")
	if broker == "" {
		t.Skip("requires engine/simulator")
	}
	known := newBrokers(nil)
	kafka := []kgo.Opt{kgo.SeedBrokers(broker), kgo.Dialer(known.Dial)}
	producer, err := newProducer(kafka)
	check(t, err)
	defer producer.Close()
	var longest time.Duration
	for range 10 {
		sent := time.Now()
		check(t, producer.ProduceSync(t.Context(), &kgo.Record{Topic: "leader-change", Value: []byte("synthetic")}).FirstErr())
		longest = max(longest, time.Since(sent))
	}
	// The new leader is there after six seconds.
	if longest < 5*time.Second || longest > 8500*time.Millisecond {
		t.Fatalf("the longest wait was %v", longest)
	}

	// A subscription that ends while it waits for events closes its connections. The
	// other streams must still be able to reach the same brokers.
	known.mu.Lock()
	clear(known.silent)
	known.mu.Unlock()
	consumer, err := newKafka(kafka, kgo.ConsumeTopics("leader-change"), kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
	check(t, err)
	waiting, stop := context.WithTimeout(t.Context(), 2*time.Second)
	defer stop()
	consumer.PollFetches(waiting)
	consumer.Close()
	time.Sleep(200 * time.Millisecond)
	known.mu.Lock()
	defer known.mu.Unlock()
	if len(known.silent) > 0 {
		t.Fatalf("closing a consumer marked a healthy broker as silent: %v", known.silent)
	}
	t.Logf("NEW_LEADER_OK longest=%v", longest)
}
