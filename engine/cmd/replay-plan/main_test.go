package main

import (
	"strings"
	"testing"
)

func TestPreview(t *testing.T) {
	s := scope{"analytics", "example", "source", "target", "v1", 0, 7}
	data := `{"Version":1,"Subscription":"analytics","Group":"example","Topic":"source","Partition":0,"Offset":7,"Timestamp":"2026-01-01T00:00:00Z","Source":"test","ID":"1","Writer":"writer/1","Catalog":"v1","Reason":"HANDLER_REJECTED","Attempts":1,"Key":null,"Value":"AAAAACkOkAM=","Headers":[{"Key":"sidecar.event-id","Value":"MQ=="},{"Key":"sidecar.source","Value":"dGVzdA=="}]}`
	if n, err := preview(s, strings.NewReader(data+"\n"+data)); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	for _, bad := range []string{"", data + "!", strings.Replace(data, "analytics", "other", 1), strings.Replace(data, "MQ==", "Mg==", 1), data + strings.Replace(data, "null", `""`, 1)} {
		if _, err := preview(s, strings.NewReader(bad)); err == nil {
			t.Fatal("accepted invalid input")
		}
	}
	if n, err := preview(s, strings.NewReader(strings.Replace(data, "00:00:00Z", "00:00:00.5+01:00", 1))); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	// A field that is missing, there twice or unknown changes what the envelope means.
	s.offset = 0
	first := strings.Replace(data, `"Offset":7`, `"Offset":0`, 1)
	if n, err := preview(s, strings.NewReader(first)); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	for _, change := range [][2]string{{`"Offset":0,`, ``}, {`"Partition":0,`, ``}, {`"Key":null,`, ``}, {`"Key":null,`, `"Key":null,"Key":null,`}, {`"Key":null,`, `"Key":null,"key":null,`}, {`"Offset"`, `"offset"`},
		{`"Offset":0,`, `"Offset":0,"Note":"",`}, {`"Key":"sidecar.source",`, `"Key":"sidecar.source","Key":"sidecar.source",`}, {`,"Headers"`, `,"Header":null,"Headers"`}} {
		bad := strings.Replace(first, change[0], change[1], 1)
		if bad == first {
			t.Fatal("no change", change)
		}
		if _, err := preview(s, strings.NewReader(bad)); err == nil {
			t.Error("accepted", change)
		}
	}
	s.offset = 7
	// An event that another application wrote has an ID from its place instead of headers.
	foreign := strings.NewReplacer(`"Source":"test"`, `"Source":"kafka"`, `"ID":"1"`, `"ID":"ab/0/7"`, `{"Key":"sidecar.event-id","Value":"MQ=="},{"Key":"sidecar.source","Value":"dGVzdA=="}`, "").Replace(data)
	if n, err := preview(s, strings.NewReader(foreign)); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if _, err := preview(s, strings.NewReader(strings.Replace(foreign, "ab/0/7", "ab/0/8", 1))); err == nil {
		t.Fatal("accepted the ID of another event")
	}
	s.target = s.topic
	if _, err := preview(s, strings.NewReader(data)); err == nil {
		t.Fatal("replay to source")
	}
}
