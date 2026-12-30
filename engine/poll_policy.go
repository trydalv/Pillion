//go:build !pollbench

package main

import "github.com/twmb/franz-go/pkg/kgo"

// Keep the benchmark's environment switches and instrumentation out of the
// release binary. The normal consumer retains its 2 MiB per-partition cap.
func (s *server) newConsumer(_ string, opts ...kgo.Opt) (*kgo.Client, error) {
	return newKafka(s.kafka, append(opts, kgo.FetchMaxPartitionBytes(2<<20))...)
}

func (*server) observePoll(_ string, _ []*kgo.Record) {}
