// Command verify-sdk is a second-language consumer for the M4 Docker test.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
func main() {
	if len(os.Args) == 4 && os.Args[1] == "-checkpoint" {
		ledger, err := strconv.ParseInt(os.Args[2], 10, 64)
		must(err)
		analytics, err := strconv.ParseInt(os.Args[3], 10, 64)
		must(err)
		checkpoint(ledger, analytics)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	conn, err := grpc.NewClient("127.0.0.1:7000", grpc.WithTransportCredentials(insecure.NewCredentials()))
	must(err)
	defer conn.Close()
	stream, err := pb.NewEventServiceClient(conn).Subscribe(ctx)
	must(err)
	const catalog = "transfers-v1@sha256:de44d025bf3f10a1205ae910621a1af0b50f654441b845511bf598cd6ddf3a33"
	open := &pb.Subscription{Binding: &pb.Open{Name: "analytics", Catalog: catalog}, Capacity: &pb.Window{Records: 64, BytesLimit: 1 << 20}}
	must(stream.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Open{Open: open}}))
	first, err := stream.Recv()
	must(err)
	if first.GetOpened().GetOrdering() != pb.Ordering_ORDERING_NONE {
		log.Fatal("unexpected order mode")
	}
	next := 0
	for next < 132 {
		frame, err := stream.Recv()
		must(err)
		results := &pb.Results{}
		for _, delivery := range frame.GetBatch().GetRecords() {
			e := delivery.Event
			if e.Source != "urn:local:transfers" {
				log.Fatal("source mismatch")
			}
			switch next {
			case 0:
				if e.Id != "0" || e.Writer != "transfer/1" || e.Key != nil || string(e.Payload) != "\x00\x90\x03" {
					log.Fatal("v1 mismatch")
				}
			case 131:
				if e.Id != "delete" || e.Payload != nil || string(e.Key) != "account" {
					log.Fatal("tombstone mismatch")
				}
			default:
				if e.Id != fmt.Sprint(next) || e.Writer != "transfer/2" || string(e.Key) != "account" || len(e.Headers) != 1 || e.Headers[0].Name != "trace" || string(e.Headers[0].Value) != e.Id {
					log.Fatal("event mismatch ", next)
				}
			}
			next++
			results.Records = append(results.Records, &pb.ProcessingResult{Token: delivery.Token, Outcome: pb.Processing_PROCESSING_SUCCESS})
		}
		if next == 132 {
			must(stream.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Drain{Drain: &pb.Drain{}}}))
		}
		must(stream.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Results{Results: results}}))
	}
	final, err := stream.Recv()
	must(err)
	if final.GetDrained() == nil {
		log.Fatal("expected drained")
	}
	fmt.Println("M4_GO_OK verified=132")
}

// Docker-only observer. Read both group positions without joining either group.
func checkpoint(ledger, analytics int64) {
	ctx, cancel := context.WithTimeout(context.Background(), 75*time.Second)
	defer cancel()
	client, err := kgo.NewClient(kgo.SeedBrokers("kafka:29092"))
	must(err)
	defer client.Close()
	for {
		ready := true
		for group, want := range map[string]int64{"local-ledger": ledger, "local-analytics": analytics} {
			req := kmsg.NewPtrOffsetFetchRequest()
			req.Group = group
			req.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: "m3-transfers", Partitions: []int32{0}}}
			r, err := req.RequestWith(ctx, client)
			must(err)
			if r.ErrorCode != 0 || len(r.Topics) != 1 || len(r.Topics[0].Partitions) != 1 {
				log.Fatal("invalid offset response for ", group)
			}
			pos := r.Topics[0].Partitions[0]
			if pos.ErrorCode != 0 || pos.Offset > want {
				log.Fatalf("%s unexpected position %d, expected %d (error %d)", group, pos.Offset, want, pos.ErrorCode)
			}
			ready = ready && pos.Offset == want
		}
		if ready {
			fmt.Printf("CHECKPOINT_OK ledger=%d analytics=%d\n", ledger, analytics)
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
}
