package main

import (
	"bytes"
	"os"
	"strings"
	"testing"
)

// Every message names the setting to correct. An address could contain a password
// by mistake and is never repeated.
func TestConfigProblems(t *testing.T) {
	raw, err := os.ReadFile("local.json")
	check(t, err)
	partition, none := `"Ordering":"partition"`, `"Ordering":"none"`
	for _, tc := range []struct{ old, new, want string }{
		{`"Mode":"local"`, `"Mode":"cloud"`, `Mode must be local or confluent`},
		{`"Mode":"local"`, `"Mode":"confluent"`, `Writers and WriterSHA256 need Mode local`},
		{`127.0.0.1:7000`, `0.0.0.0:7000`, `0.0.0.0:7000, needs OpenToNetwork`},
		{`127.0.0.1:7000`, `pillion:7000","OpenToNetwork":true,"OTLP":"`, `Listen must be a loopback IP address`},
		{`127.0.0.1:7000`, `0.0.0.0:9464","OpenToNetwork":true,"OTLP":"`, `Listen and MetricsListen have the same port`},
		{`"Mode":"local"`, `"Mode":"confluent","OpenToNetwork":true`, `OpenToNetwork needs Mode local`},
		{`127.0.0.1:9464`, `127.0.0.1:7000`, `Listen and MetricsListen have the same address`},
		{`127.0.0.1:9464`, `0.0.0.0:7000`, `Listen and MetricsListen have the same port`},
		{`127.0.0.1:9464`, `metrics:9464`, `MetricsListen must be an IP address with a port`},
		{`"PageSeconds":10`, `"PageSeconds":10,"TraceSample":1,"OTLP":"https://user:hunter2@collector:4317"`, `OTLP must be one host name or IP address`},
		{`"PageSeconds":10`, `"PageSeconds":10,"TraceSample":1,"OTLP":"127.0.0.1:4317","OTLPCAFile":"/ca.pem"`, `OTLPCAFile needs an OTLP address outside the pod`},
		{`"kafka:29092"`, `"https://user:hunter2@kafka:9092"`, `Broker must be one host name with a port`},
		{`"kafka:29092"`, `"a:9092,b:9092"`, `Broker must be one host name with a port`},
		{`"transfers-v1"`, `"transfers-v1@sha256:1"`, `Catalog must be a name without a checksum`},
		{`"urn:local:transfers"`, `""`, `Source is missing`},
		{`"transfer/2":42`, `"transfer/2":41`, `the writers "transfer/1" and "transfer/2" have the same schema ID`},
		{`"transfer/2":42`, `"transfer/2":0`, `writer "transfer/2" in Writers needs`},
		{`"transfer/1":"8e5b`, `"transfer/1":"zz5b`, `WriterSHA256 needs 64 hexadecimal digits for writer "transfer/1"`},
		{`{"transfers":"m3-transfers"}`, `{"transfers":" "}`, `destination "transfers" needs a name and a topic`},
		{`local-analytics`, `local-ledger`, `the subscriptions "analytics" and "ledger" have the same Group`},
		{`"Group":"local-ledger",`, ``, `subscription "ledger" needs a name, a Topic and a Group`},
		{partition, `"Ordering":"keys"`, `subscription "ledger": Ordering must be none, key or partition`},
		{`"MissingOffset":"earliest",` + none, `"MissingOffset":"latest",` + none, `subscription "analytics": MissingOffset must be stop or earliest`},
		{partition, partition + `,"OnFailure":"skip"`, `subscription "ledger": OnFailure must be stop or wait`},
		{partition, partition + `,"WarnAgeSeconds":-1`, `subscription "ledger": WarnAgeSeconds must be`},
		{partition, partition + `,"QuarantineTopic":"q"`, `subscription "ledger": QuarantineTopic needs Ordering none`},
		{none, none + `,"QuarantineTopic":"m3-transfers"`, `subscription "analytics": QuarantineTopic is also a topic for ordinary events`},
		{`"PollRecords":500`, `"PollRecords":501`, `PollRecords is 501 and must be between 1 and 500`},
		{`"PageSeconds":10`, `"PageSeconds":0`, `PageSeconds is 0 and must be between 1 and 15`},
		{`"PageSeconds":10`, `"PageSeconds":10,"OTLP":"127.0.0.1:4317"`, `OTLP and TraceSample need each other`},
		{`"PageSeconds":10`, `"PageSeconds":10,"TraceSample":2`, `TraceSample must be between 0 and 1`},
		{`"PollRecords":500`, `"PollRecords":"500"`, `PollRecords has the wrong type, string`},
		{`"PollRecords":500`, `"PollRecords":500.5`, `PollRecords has the wrong type, number 500.5`},
		{`"PollRecords":500`, `"PollRecords":{}`, `PollRecords has the wrong type, object`},
		{`"PollRecords":500`, `"PollRecords":"hunter2"`, `PollRecords has the wrong type, string`},
		{`"kafka:29092"`, `true`, `Broker has the wrong type, true`},
		{`"PollRecords":500,`, `"PollRecords":500`, `on line 19`},
		{`"Listen"`, `"Listn"`, `unknown field "Listn", on line 3`},
		{`"Group":"local-ledger"`, `"Grup":"local-ledger"`, `unknown field "Subscriptions.ledger.Grup"`},
		// The last one used to win without a word, so an order could be lost.
		{partition, partition + "," + none, `Subscriptions.ledger.Ordering is there twice`},
		{partition, partition + `,"ordering":"none"`, `Subscriptions.ledger.ordering is there twice`},
		{`"PollRecords":500,`, `"PollRecords":500,` + "\n" + `"PollRecords":1,`, `PollRecords is there twice, the second time on line 19`},
		{`{"transfers":"m3-transfers"}`, `{"transfers":"m3-transfers","transfers":"hunter2"}`, `Destinations.transfers is there twice`},
	} {
		if bytes.Count(raw, []byte(tc.old)) != 1 {
			t.Fatalf("%s is not in the file once", tc.old)
		}
		_, err := load(strings.NewReader(strings.Replace(string(raw), tc.old, tc.new, 1)))
		if err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), "hunter2") {
			t.Errorf("%s: got %v", tc.new, err)
		}
	}
	if _, err := load(strings.NewReader(strings.ToLower(string(raw)))); err != nil {
		t.Errorf("names in small letters: %v", err)
	}
	for text, want := range map[string]string{
		"":                       "the file ends too early",
		string(raw[:len(raw)/2]): "the file ends too early",
		string(raw) + "{}":       "there is more text after the closing brace",
		"[]":                     "the file must contain one JSON object",
	} {
		if _, err := load(strings.NewReader(text)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%.10q: got %v", text, err)
		}
	}
}

// On a developer's computer the application runs outside the sidecar's container.
func TestOpenToNetwork(t *testing.T) {
	raw, err := os.ReadFile("local.json")
	check(t, err)
	for _, address := range []string{"0.0.0.0:7000", "[::]:7000", "127.0.0.1:7000"} {
		c, err := load(strings.NewReader(strings.Replace(string(raw), `127.0.0.1:7000"`, address+`","OpenToNetwork":true`, 1)))
		check(t, err)
		c.Mode = "confluent"
		if c.validate() == nil {
			t.Fatal("open to the network in the cloud")
		}
		c.OpenToNetwork = false
		if err := c.validate(); err == nil || strings.Contains(err.Error(), "OpenToNetwork") {
			t.Fatal("wrong advice", err)
		}
	}
}
