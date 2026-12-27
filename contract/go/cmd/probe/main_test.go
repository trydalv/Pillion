package main

import (
	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/trydalv/kafka-tcp-sidecar/contract/session"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"testing"
)

func TestOpen(t *testing.T) {
	for _, tc := range []struct {
		o    *pb.Open
		code codes.Code
	}{
		{nil, codes.InvalidArgument},
		{&pb.Open{Name: "other"}, codes.PermissionDenied},
		{&pb.Open{Name: "transfers", Catalog: "other"}, codes.FailedPrecondition},
	} {
		if _, err := open(tc.o); status.Code(err) != tc.code {
			t.Fatal(err)
		}
	}
}

// A future, unknown oneof arm must not select any supported action.
func TestUnknownArm(t *testing.T) {
	var req pb.SubscribeRequest
	if err := proto.Unmarshal([]byte{0x9a, 0x06, 0x00}, &req); err != nil || req.Frame != nil {
		t.Fatal(err)
	}
}

func TestPublicationBoundaries(t *testing.T) {
	srv := &server{}
	for _, e := range []*pb.Event{nil, {}, {Id: "a", Payload: []byte{}},
		{Id: "a", Source: "forged"}, {Id: "a", Writer: "transfer/1"},
		{Id: "a", Key: make([]byte, session.MaxEvent)}} {
		if r := srv.accept(&pb.Submission{Attempt: 9, Event: e}); r.Outcome != pb.Publication_PUBLICATION_REJECTED || r.Attempt != 9 {
			t.Fatal(r)
		}
	}
	if len(srv.events) != 0 {
		t.Fatal("rejected records were delivered")
	}
}
