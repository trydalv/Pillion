package main

import (
	"bytes"
	"context"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/trydalv/kafka-tcp-sidecar/engine/internal/cloud"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestTopicCatalogID(t *testing.T) {
	local := config(t)
	if got := local.catalogID("m3-transfers"); got != fixtureCatalog {
		t.Fatalf("unexpected fixture catalog %s", got)
	}
	// Pin order, hash case and unrelated schemas must not influence this binding.
	cfg := Config{Mode: "confluent", Catalog: local.Catalog, Cloud: &cloud.Config{Pins: []cloud.Pin{
		{Topic: "output", Writer: "transfer/2", SHA256: local.WriterSHA256["transfer/2"]},
		{Topic: "input", Writer: "transfer/2", SHA256: strings.ToUpper(local.WriterSHA256["transfer/2"])},
		{Topic: "input", Writer: "transfer/1", SHA256: local.WriterSHA256["transfer/1"]},
	}}}
	if cfg.catalogID("input") != fixtureCatalog || cfg.catalogID("output") == fixtureCatalog {
		t.Fatal("catalog must match exactly the writers on the selected topic")
	}
	cfg.Cloud.Pins[2].SHA256 = strings.Repeat("0", 64)
	if cfg.catalogID("input") == fixtureCatalog {
		t.Fatal("changed retained schema was accepted")
	}
	cfg.Cloud.Pins[2].SHA256 = local.WriterSHA256["transfer/1"]
	cfg.Cloud.Pins[2].Writer = "transfer/old"
	if cfg.catalogID("input") == fixtureCatalog {
		t.Fatal("changed writer reference was accepted")
	}
}

func TestInvalidCatalogPins(t *testing.T) {
	raw, err := os.ReadFile("local.json")
	check(t, err)
	for _, change := range [][2]string{
		{"transfers-v1", "transfers-v1@sha256:manual"},
		{config(t).WriterSHA256["transfer/1"], "invalid"},
		{`"transfer/1":41`, `"other":41`},
	} {
		changed := bytes.Replace(raw, []byte(change[0]), []byte(change[1]), 1)
		if _, err := load(bytes.NewReader(changed)); err == nil {
			t.Fatal("accepted invalid or incomplete local writer pins")
		}
	}
}

func TestCatalogRejectedBeforeBrokerAccess(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s, err := start(config(t), ctx.Done())
	check(t, err)
	defer s.producer.Close()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	g := s.rpc()
	defer g.Stop()
	go g.Serve(l)
	client := m6Client(t, l.Addr().String())
	for _, id := range []string{s.cfg.Catalog, s.cfg.Catalog + "@sha256:" + strings.Repeat("0", 64)} {
		pub, err := client.Publish(ctx)
		check(t, err)
		check(t, pub.Send(&pb.PublishRequest{Frame: &pb.PublishRequest_Open{Open: &pb.Open{Name: "transfers", Catalog: id}}}))
		if _, err := pub.Recv(); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("publisher open returned %v", err)
		}
		sub, err := client.Subscribe(ctx)
		check(t, err)
		request := &pb.Subscription{Binding: &pb.Open{Name: "ledger", Catalog: id}, Capacity: &pb.Window{Records: 1, BytesLimit: 1024}}
		check(t, sub.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Open{Open: request}}))
		if _, err := sub.Recv(); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("subscriber open returned %v", err)
		}
		if _, ok := s.recovery.Load("ledger"); ok {
			t.Fatal("mismatched catalog initialized the subscription")
		}
	}
}
