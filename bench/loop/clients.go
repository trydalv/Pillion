package main

import (
	"context"
	"log"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/twmb/franz-go/pkg/kgo"
)

const broker = "kafka:29092"
const topic = "sidecar-m1"

func openProducer(name string) (submit, func()) {
	switch name {
	case "franz":
		p, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.RequiredAcks(kgo.AllISRAcks()),
			kgo.ProducerLinger(5*time.Millisecond), kgo.RecordDeliveryTimeout(time.Minute),
			kgo.ProducerBatchMaxBytes(16384), kgo.ProducerBatchCompression(kgo.NoCompression()))
		if err != nil {
			log.Fatal(err)
		}
		return func(ctx context.Context, key, value []byte, cb func(error)) {
			p.Produce(ctx, &kgo.Record{Topic: topic, Key: key, Value: value}, func(_ *kgo.Record, err error) { cb(err) })
		}, p.Close
	case "confluent":
		p, err := kafka.NewProducer(&kafka.ConfigMap{
			"bootstrap.servers": broker, "acks": "all", "enable.idempotence": true,
			"linger.ms": 5, "delivery.timeout.ms": 60000, "batch.size": 16384,
			"compression.type": "none", "partitioner": "murmur2_random",
		})
		if err != nil {
			log.Fatal(err)
		}
		go func() {
			for ev := range p.Events() {
				if m, ok := ev.(*kafka.Message); ok {
					cb := m.Opaque.(func(error))
					cb(m.TopicPartition.Error)
				}
			}
		}()
		t := topic
		return func(_ context.Context, key, value []byte, cb func(error)) {
			err := p.Produce(&kafka.Message{TopicPartition: kafka.TopicPartition{Topic: &t, Partition: kafka.PartitionAny},
				Key: key, Value: value, Opaque: cb}, nil)
			if err != nil {
				cb(err)
			}
		}, p.Close
	default:
		panic("unknown producer")
	}
}
