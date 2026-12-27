package main

import (
	"fmt"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"sidecar.local/loop/pb"
)

// Benchmark only: explicit offsets and a single continuous assignment.
// An empty first frame signals assignment. Warm-up absorbs initial fetch latency.
func (srv server) Read(req *pb.ReadPlan, stream grpc.ServerStreamingServer[pb.Delivery]) error {
	if len(req.Starts) == 0 || req.Batch < 1 || req.Batch > 1024 || req.Rounds < 1 || req.Rounds > 120 || req.RecordsPerRound < 1 || req.RecordsPerRound > 1000000 {
		return fmt.Errorf("invalid read plan")
	}
	var n uint32
	out := deliveryBatch{limit: req.Batch, round: req.RecordsPerRound, send: func(keys, values [][]byte) error {
		return stream.Send(&pb.Delivery{Keys: keys, Values: values})
	}}
	emit := func(key, value []byte) error {
		n++
		return out.add(n, key, value)
	}
	total := req.Rounds * req.RecordsPerRound
	switch srv.client {
	case "franz":
		offsets := make(map[int32]kgo.Offset)
		for partition, start := range req.Starts {
			offsets[partition] = kgo.NewOffset().At(start)
		}
		c, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: offsets}))
		if err != nil {
			return err
		}
		defer c.Close()
		if err := stream.Send(&pb.Delivery{}); err != nil {
			return err
		}
		for n < total {
			fetches := c.PollRecords(stream.Context(), 4096)
			if errs := fetches.Errors(); len(errs) > 0 {
				return errs[0].Err
			}
			it := fetches.RecordIter()
			for !it.Done() && n < total {
				r := it.Next()
				if err := emit(r.Key, r.Value); err != nil {
					return err
				}
			}
		}
	case "confluent":
		c, err := kafka.NewConsumer(&kafka.ConfigMap{
			"bootstrap.servers": broker, "group.id": "sidecar-m1-manual",
			"enable.auto.commit": false, "enable.auto.offset.store": false, "auto.offset.reset": "error",
		})
		if err != nil {
			return err
		}
		defer c.Close()
		t := topic
		var offsets []kafka.TopicPartition
		for partition, start := range req.Starts {
			offsets = append(offsets, kafka.TopicPartition{Topic: &t, Partition: partition, Offset: kafka.Offset(start)})
		}
		if err := c.Assign(offsets); err != nil {
			return err
		}
		if err := stream.Send(&pb.Delivery{}); err != nil {
			return err
		}
		for n < total {
			if err := stream.Context().Err(); err != nil {
				return err
			}
			switch ev := c.Poll(100).(type) {
			case *kafka.Message:
				if ev.TopicPartition.Error != nil {
					return ev.TopicPartition.Error
				}
				if err := emit(ev.Key, ev.Value); err != nil {
					return err
				}
			case kafka.Error:
				return ev
			}
		}
	default:
		return fmt.Errorf("no Kafka adapter")
	}
	return nil
}
