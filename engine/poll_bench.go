//go:build pollbench

package main

import (
	"os"
	"sync/atomic"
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

// Encoded record bytes held by the client between a Fetch response and a poll.
// This excludes struct overhead and pages held by the engine.
var benchBuffered, benchBufferedPeak atomic.Int64

func benchSize(r *kgo.Record) int64 {
	n := len(r.Key) + len(r.Value)
	for _, h := range r.Headers {
		n += len(h.Key) + len(h.Value)
	}
	return int64(n)
}

func (benchFetches) OnFetchRecordBuffered(r *kgo.Record) {
	n := benchBuffered.Add(benchSize(r))
	for {
		peak := benchBufferedPeak.Load()
		if n <= peak || benchBufferedPeak.CompareAndSwap(peak, n) {
			return
		}
	}
}

func (benchFetches) OnFetchRecordUnbuffered(r *kgo.Record, _ bool) {
	benchBuffered.Add(-benchSize(r))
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
	limit := int32(partitionFetch)
	switch os.Getenv("PARTITION_FETCH_KIB") {
	case "2":
		limit = 2 << 10
	case "8":
		limit = 8 << 10
	case "512":
		limit = 512 << 10
	case "2048":
		limit = 2 << 20
	case "", "256": // the release setting
	default:
		return nil, badConfig
	}
	opts = append(opts, kgo.FetchMaxPartitionBytes(limit), kgo.WithHooks(benchFetches{s.metrics, name}))
	// Later options win. Unset keeps the engine's one fetch per broker.
	switch os.Getenv("FETCH_SLOTS") {
	case "":
	case "0": // one per broker, the client's own default
		opts = append(opts, kgo.MaxConcurrentFetches(-1))
	case "1":
		opts = append(opts, kgo.MaxConcurrentFetches(1))
	case "2":
		opts = append(opts, kgo.MaxConcurrentFetches(2))
	case "3":
		opts = append(opts, kgo.MaxConcurrentFetches(3))
	default:
		return nil, badConfig
	}
	switch os.Getenv("FETCH_WAIT_MS") {
	case "", "5000": // the client's default
	case "250":
		opts = append(opts, kgo.FetchMaxWait(250*time.Millisecond))
	default:
		return nil, badConfig
	}
	switch os.Getenv("SESSION_SECONDS") {
	case "", "12": // the release setting
	case "45": // the client's default
		opts = append(opts, kgo.SessionTimeout(45*time.Second))
	default:
		return nil, badConfig
	}
	if os.Getenv("CLIENT_LOG") == "1" {
		opts = append(opts, kgo.WithLogger(kgo.BasicLogger(os.Stderr, kgo.LogLevelInfo, func() string {
			return time.Now().UTC().Format("15:04:05.000 ")
		})))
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
