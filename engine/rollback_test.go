package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"testing"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The simulator forces one record per partition to isolate checkpoint safety
// from the independent default-partitioner comparison in the JVM fixture.
func TestCatalogRollback(t *testing.T) {
	addr := os.Getenv("TXN_SIMULATOR")
	if addr == "" {
		t.Skip("run the isolated engine simulator")
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil || !net.ParseIP(host).IsLoopback() {
		t.Fatal("simulator must be loopback")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	readConfig := func(version string) Config {
		f, err := os.Open("../sdk/fixtures/" + version + ".json")
		check(t, err)
		defer f.Close()
		c, err := load(f)
		check(t, err)
		c.Broker = addr
		return c
	}
	expanded, original := readConfig("expanded"), readConfig("original")
	binding := expanded.Subscriptions["ledger"]
	old := original.Subscriptions["ledger"]
	if old.Group != binding.Group || old.Topic != binding.Topic || expanded.Catalog != original.Catalog {
		t.Fatal("rollback must reuse the group, topic and logical catalog name")
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(addr), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	check(t, err)
	defer client.Close()
	const partitions = 7
	seed := func(version int) {
		for i := range partitions {
			value := []byte{0, 0, 0, 0, byte(40 + version), byte(i * 2), 144, 3}
			if version == 2 {
				value = append(value, 6, 'E', 'U', 'R')
			}
			r := &kgo.Record{Topic: binding.Topic, Partition: int32(i), Value: value, Headers: []kgo.RecordHeader{
				{Key: sourceHeader, Value: []byte("urn:fixture:sim")},
				{Key: idHeader, Value: []byte(fmt.Sprintf("v%d-%d", version, i))},
			}}
			check(t, client.ProduceSync(ctx, r).FirstErr())
		}
	}
	checkpoint := func(want int64) {
		t.Helper()
		req := kmsg.NewPtrOffsetFetchRequest()
		req.Group = binding.Group
		req.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: binding.Topic, Partitions: []int32{0, 1, 2, 3, 4, 5, 6}}}
		result, err := req.RequestWith(ctx, client)
		check(t, err)
		if result.ErrorCode != 0 || len(result.Topics) != 1 || len(result.Topics[0].Partitions) != partitions {
			t.Fatal("missing rollback offsets")
		}
		var seen [partitions]bool
		for _, p := range result.Topics[0].Partitions {
			if p.ErrorCode != 0 || p.Offset != want || seen[p.Partition] {
				t.Fatalf("partition %d position %d, expected %d (error %d)", p.Partition, p.Offset, want, p.ErrorCode)
			}
			seen[p.Partition] = true
		}
	}
	run := func(c Config, version int) {
		t.Helper()
		s, err := start(c, ctx.Done())
		check(t, err)
		defer s.producer.Close()
		l, err := net.Listen("tcp", "127.0.0.1:0")
		check(t, err)
		g := s.rpc()
		defer g.Stop()
		go g.Serve(l)
		stream, err := m6Client(t, l.Addr().String()).Subscribe(ctx)
		check(t, err)
		opening := &pb.Subscription{
			Binding:  &pb.Open{Name: "ledger", Catalog: c.catalogID(binding.Topic)},
			Capacity: &pb.Window{Records: 1, BytesLimit: 1 << 20},
		}
		check(t, stream.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Open{Open: opening}}))
		hello, err := stream.Recv()
		check(t, err)
		if hello.GetOpened().GetOrdering() != pb.Ordering_ORDERING_PARTITION {
			t.Fatal("expected partition ordering")
		}
		if version == 0 {
			if _, err := stream.Recv(); status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "unrecognized record or writer" {
				t.Fatalf("expected an unsupported writer, got %v", err)
			}
			return
		}
		pending := make(map[string]bool)
		for i := range partitions {
			pending[fmt.Sprintf("v%d-%d", version, i)] = true
		}
		for len(pending) > 0 {
			frame, err := stream.Recv()
			check(t, err)
			records := frame.GetBatch().GetRecords()
			if len(records) != 1 || !pending[records[0].Event.Id] || records[0].Event.Writer != fmt.Sprintf("transfer/%d", version) {
				t.Fatal("unexpected delivery during rollback")
			}
			delete(pending, records[0].Event.Id)
			if len(pending) == 0 {
				drain(t, stream)
			}
			ack(t, stream, records[0].Token, pb.Processing_PROCESSING_SUCCESS)
		}
		finish(t, stream)
	}
	seed(1)
	run(expanded, 1)
	checkpoint(1)
	seed(2)
	run(original, 0)
	checkpoint(1)
	run(expanded, 2)
	checkpoint(2)
	t.Log("ROLLBACK_OK partitions=7 before=1 blocked=1 restored=2")
}
