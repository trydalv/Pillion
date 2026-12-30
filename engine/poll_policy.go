//go:build !pollbench

package main

import "github.com/twmb/franz-go/pkg/kgo"

// Keep the benchmark's environment switches and instrumentation out of the
// release binary.
func (s *server) newConsumer(_ string, opts ...kgo.Opt) (*kgo.Client, error) {
	return newKafka(s.kafka, opts...)
}

func (*server) observePoll(_ string, _ []*kgo.Record) {}
