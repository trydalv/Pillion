//go:build pollbench

package main

import (
	"os"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Only the local performance image builds with pollbench. Observe successful
// broker fetch writes separately from nonempty application polls.
type benchFetches struct {
	metrics *telemetry
	name    string
}

func (h benchFetches) OnBrokerWrite(_ kgo.BrokerMetadata, key int16, _ int, _, _ time.Duration, err error) {
	if err == nil && key == kmsg.NewPtrFetchRequest().Key() {
		h.metrics.count(h.name, "pollbench", "fetch_requests", 1)
	}
}

func (s *server) newConsumer(name string, opts ...kgo.Opt) (*kgo.Client, error) {
	if s.cfg.Mode != "local" {
		return nil, badConfig
	}
	limit := int32(2 << 20)
	switch os.Getenv("PARTITION_FETCH_KIB") {
	case "2":
		limit = 2 << 10
	case "8":
		limit = 8 << 10
	case "", "2048":
	default:
		return nil, badConfig
	}
	opts = append(opts, kgo.FetchMaxPartitionBytes(limit), kgo.WithHooks(benchFetches{s.metrics, name}))
	// Later options win. Unset keeps the engine's single concurrent fetch.
	switch os.Getenv("FETCH_SLOTS") {
	case "":
	case "1":
		opts = append(opts, kgo.MaxConcurrentFetches(1))
	case "3":
		opts = append(opts, kgo.MaxConcurrentFetches(3))
	default:
		return nil, badConfig
	}
	return newKafka(s.kafka, opts...)
}

func (s *server) observePoll(name string, records []*kgo.Record) {
	counts := make(map[int32]int)
	var largest int
	for _, r := range records {
		counts[r.Partition]++
		largest = max(largest, counts[r.Partition])
	}
	s.metrics.count(name, "pollbench", "polls", 1)
	s.metrics.count(name, "pollbench", "polled_records", len(records))
	s.metrics.count(name, "pollbench", "partition_sum", len(counts))
	s.metrics.count(name, "pollbench", "largest_sum", largest)
	if len(counts) == 1 {
		s.metrics.count(name, "pollbench", "single_polls", 1)
	}
}
