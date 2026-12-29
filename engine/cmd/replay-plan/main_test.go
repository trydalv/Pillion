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
	s.target = s.topic
	if _, err := preview(s, strings.NewReader(data)); err == nil {
		t.Fatal("replay to source")
	}
}
