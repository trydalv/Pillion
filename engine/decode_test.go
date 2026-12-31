package main

import (
	"strings"
	"testing"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/twmb/franz-go/pkg/kgo"
)

// An event that the sidecar cannot read stops the subscription, so the message has
// to say what is wrong with it.
func TestUnreadableEvents(t *testing.T) {
	s := server{cfg: config(t)}
	for want, change := range map[string]func(*kgo.Record){
		"has no schema ID in front of its value":                  func(r *kgo.Record) { r.Value = []byte("{}") },
		"has schema ID 57, which is not configured":               func(r *kgo.Record) { r.Value[4] = 57 },
		"has no header sidecar.event-id":                          func(r *kgo.Record) { r.Headers = r.Headers[1:] },
		"has no header sidecar.source":                            func(r *kgo.Record) { r.Headers = r.Headers[:1] },
		"has more than one or an invalid header sidecar.source":   func(r *kgo.Record) { r.Headers = append(r.Headers, r.Headers[1]) },
		"has more than one or an invalid header sidecar.event-id": func(r *kgo.Record) { r.Headers[0].Value = nil },
		"has a header without a valid name":                       func(r *kgo.Record) { r.Headers = append(r.Headers, kgo.RecordHeader{}) },
	} {
		r, reason := s.encode("topic", &pb.Event{Id: "customer-7", Writer: "transfer/2", Payload: []byte{1}})
		if reason != "" {
			t.Fatal(reason)
		}
		change(r)
		if _, err := s.decode(r); err == nil || err.Error() != want || strings.Contains(err.Error(), "customer") {
			t.Errorf("want %q, got %v", want, err)
		}
	}
}
