package main

import (
	"net"
	"os"
	"strings"
	"testing"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/trydalv/kafka-tcp-sidecar/engine/internal/cloud"
)

func TestCloudModes(t *testing.T) {
	raw, err := os.ReadFile("local.json")
	check(t, err)
	for _, mode := range []string{"", "confluent", "dev"} {
		if _, err := load(strings.NewReader(strings.Replace(string(raw), `"local"`, `"`+mode+`"`, 1))); err == nil {
			t.Fatal("mode accepted", mode)
		}
	}
	c := config(t)
	c.Mode = "confluent"
	s := server{cfg: c, catalog: cloud.Catalog{"topic-a": {"transfer/1": 70}, "topic-b": {"transfer/2": 80}}}
	event := &pb.Event{Id: "a", Writer: "transfer/1", Payload: []byte{14, 144, 3}}
	if _, reason := s.encode("topic-b", event); reason != "UNKNOWN_WRITER" {
		t.Fatal(reason)
	}
	r, reason := s.encode("topic-a", event)
	if reason != "" {
		t.Fatal(reason)
	}
	if _, err := s.decode(r); err != nil {
		t.Fatal(err)
	}
	r.Topic = "topic-b"
	if _, err := s.decode(r); err == nil {
		t.Fatal("wrong topic accepted")
	}
}

func TestProbe(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	s := &server{}
	g := s.rpc()
	go g.Serve(l)
	defer g.Stop()
	check(t, probe(l.Addr().String(), ""))
}
