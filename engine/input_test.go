package main

import (
	"testing"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
)

// Supply retained Kafka bytes directly. An encode/decode round trip could
// conceal a matching mistake on both sides of the sidecar.
func TestRetainedInput(t *testing.T) {
	s := server{cfg: config(t)}
	id := kgo.RecordHeader{Key: "sidecar.event-id", Value: []byte("7")}
	source := kgo.RecordHeader{Key: "sidecar.source", Value: []byte("urn:fixture")}
	for _, tc := range []struct {
		name, writer     string
		key, wire, datum []byte
	}{
		{"old writer with null key", "transfer/1", nil, []byte{0, 0, 0, 0, 41, 14, 144, 3}, []byte{14, 144, 3}},
		{"new writer with empty key", "transfer/2", []byte{}, []byte{0, 0, 0, 0, 42, 14, 144, 3, 6, 69, 85, 82}, []byte{14, 144, 3, 6, 69, 85, 82}},
		{"tombstone with binary key", "", []byte{0, 255}, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			record := &kgo.Record{Topic: "m3-transfers", Key: tc.key, Value: tc.wire,
				Headers: []kgo.RecordHeader{
					{Key: "tag"}, source, {Key: "tag", Value: []byte{}}, id, {Key: "tag", Value: []byte{0, 255}},
				}}
			event, err := s.decode(record)
			check(t, err)
			encoded, err := proto.Marshal(event)
			check(t, err)
			var got pb.Event
			check(t, proto.Unmarshal(encoded, &got))
			want := &pb.Event{Id: "7", Source: "urn:fixture", Key: tc.key, Payload: tc.datum, Writer: tc.writer,
				Headers: []*pb.Header{{Name: "tag"}, {Name: "tag", Value: []byte{}}, {Name: "tag", Value: []byte{0, 255}}}}
			if !proto.Equal(&got, want) {
				t.Fatal("event identity, writer, optional bytes or header order changed")
			}
		})
	}
}

func TestUnsupportedInput(t *testing.T) {
	s := server{cfg: config(t)}
	id := kgo.RecordHeader{Key: "sidecar.event-id", Value: []byte("7")}
	source := kgo.RecordHeader{Key: "sidecar.source", Value: []byte("urn:fixture")}
	valid := []kgo.RecordHeader{id, source}
	v1 := []byte{0, 0, 0, 0, 41, 14, 144, 3}
	for _, tc := range []struct {
		name    string
		wire    []byte
		headers []kgo.RecordHeader
	}{
		{"legacy without identity", v1, nil},
		{"missing source", v1, []kgo.RecordHeader{id}},
		{"tombstone missing id", nil, []kgo.RecordHeader{source}},
		{"null id", v1, []kgo.RecordHeader{source, {Key: id.Key}}},
		{"empty source", v1, []kgo.RecordHeader{id, {Key: source.Key, Value: []byte{}}}},
		{"invalid UTF-8 id", v1, []kgo.RecordHeader{source, {Key: id.Key, Value: []byte{255}}}},
		{"duplicate id", v1, []kgo.RecordHeader{id, source, id}},
		{"conflicting id", v1, []kgo.RecordHeader{id, source, {Key: id.Key, Value: []byte("8")}}},
		{"conflicting source", v1, []kgo.RecordHeader{id, source, {Key: source.Key, Value: []byte("urn:other")}}},
		{"unknown schema id", []byte{0, 0, 0, 0, 99, 14, 144, 3}, valid},
		{"empty non-null value", []byte{}, valid},
		{"truncated frame", []byte{0, 0, 0, 0}, valid},
		{"unknown magic byte", []byte{1, 0, 0, 0, 41, 14, 144, 3}, valid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			event, err := s.decode(&kgo.Record{Topic: "m3-transfers", Value: tc.wire, Headers: tc.headers})
			if err == nil || event != nil {
				t.Fatal("unsupported record reached delivery")
			}
		})
	}
}
