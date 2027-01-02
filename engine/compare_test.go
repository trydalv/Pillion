package main

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/trydalv/kafka-tcp-sidecar/engine/internal/cloud"
)

// A new field must have an explicit rollout decision.
func TestCompareFieldCoverage(t *testing.T) {
	for typ, fields := range map[reflect.Type]string{
		reflect.TypeFor[Config]():       "MetricsListen OTLP OTLPCAFile TraceSample Mode Cloud Listen Broker Catalog Source OpenToNetwork Writers WriterSHA256 Destinations Subscriptions PollRecords PageSeconds",
		reflect.TypeFor[Subscription](): "Topic Group Ordering QuarantineTopic MissingOffset OnFailure WarnAgeSeconds",
		reflect.TypeFor[cloud.Config](): "Registry Pins",
		reflect.TypeFor[cloud.Pin]():    "Topic Writer Subject Version SHA256",
	} {
		var got []string
		for f := range typ.Fields() {
			got = append(got, f.Name)
		}
		if strings.Join(got, " ") != fields {
			t.Errorf("review comparison rules for %s: %v", typ, got)
		}
	}
}

func TestCompareFiles(t *testing.T) {
	data, err := os.ReadFile("local.json")
	check(t, err)
	current := string(data)
	next := filepath.Join(t.TempDir(), "private-marker")
	for _, tc := range []struct {
		old, replacement, want string
		ok                     bool
	}{
		{`"PollRecords":500`, `"PollRecords":250`, "TUNING PollRecords\nRESULT TUNING\n", true},
		{`"Ordering":"partition"`, `"Ordering":"partition","OnFailure":"stop"`, "RESULT UNCHANGED\n", true},
		{"local-ledger", "private-marker", "MIGRATION Subscriptions[2].Group\nRESULT MIGRATION\n", false},
		{"kafka:29092", "private-marker:9092", "REVIEW Broker: verify cluster identity before rollout\nRESULT REVIEW\n", false},
		{`"transfers":"m3-transfers"`, `"transfers":"private-marker"`, "MIGRATION Destinations[1].Topic\nRESULT MIGRATION\n", false},
		{`"PollRecords":500`, `"PollRecords":500,"pollrecords":10`, "INVALID: check the proposed configuration separately\n", false},
		{`"PollRecords"`, `"private-marker"`, "INVALID: check the proposed configuration separately\n", false},
	} {
		changed := strings.Replace(current, tc.old, tc.replacement, 1)
		if changed == current {
			t.Fatal("fixture changed", tc.old)
		}
		check(t, os.WriteFile(next, []byte(changed), 0600))
		var out strings.Builder
		if ok := compareFiles([]string{"local.json", next}, false, &out); ok != tc.ok || out.String() != tc.want {
			t.Errorf("%s: got %v %q, want %v %q", tc.old, ok, out.String(), tc.ok, tc.want)
		}
	}
	for _, args := range [][]string{nil, {"local.json"}, {next, "local.json"}, {"local.json", "local.json"}, {next + ".missing", "local.json"}} {
		var out strings.Builder
		if compareFiles(args, true, &out) || !strings.HasPrefix(out.String(), "INVALID") || strings.Contains(out.String(), "private-marker") {
			t.Fatal(out.String())
		}
	}
}

func TestCompareMissingOffsetDefaults(t *testing.T) {
	for _, tc := range []struct{ file, name, same, different string }{
		{"local.json", "ledger", "earliest", "stop"},
		{"../deployment/confluent/config/sidecar.json", "incoming", "stop", "earliest"},
	} {
		a, err := readComparisonFile(tc.file)
		check(t, err)
		b, err := readComparisonFile(tc.file)
		check(t, err)
		sub := a.Subscriptions[tc.name]
		sub.MissingOffset = ""
		a.Subscriptions[tc.name] = sub
		for _, value := range []string{tc.same, tc.different} {
			sub.MissingOffset = value
			b.Subscriptions[tc.name] = sub
			want := unchanged
			if value == tc.different {
				want = review
			}
			if got := compareConfigs(a, b); got.level != want {
				t.Errorf("%s omitted vs %s: want %s, got %s", a.Mode, value, want, got)
			}
		}
	}
}

func TestCompareChanges(t *testing.T) {
	a, b := config(t), config(t)
	s := b.Subscriptions["ledger"]
	s.MissingOffset = ""
	s.Ordering = "key"
	b.Subscriptions["ledger"] = s
	delete(b.Writers, "transfer/2")
	delete(b.WriterSHA256, "transfer/2")
	check(t, b.validate())
	report := compareConfigs(a, b)
	if report.level != review || report.count != 3 {
		t.Fatal(report)
	}
	s.MissingOffset = "stop"
	b.Subscriptions["ledger"] = s
	b.Destinations["private-marker"] = b.Destinations["transfers"]
	delete(b.Destinations, "transfers")
	b.PageSeconds = 1
	report = compareConfigs(a, b)
	if report.level != migration || !strings.Contains(report.String(), "added") || !strings.Contains(report.String(), "removed") || strings.Contains(report.String(), "private-marker") {
		t.Fatal(report)
	}
	for i := range 90 {
		b.Destinations[fmt.Sprint(i)] = "topic"
	}
	s.Group = "private-marker"
	b.Subscriptions["ledger"] = s
	b.Destinations["transfers"] = "m3-transfers"
	report = compareConfigs(a, b)
	if report.level != migration || strings.Count(report.String(), "\n") != maxDetails+2 || report.String() != compareConfigs(a, b).String() {
		t.Fatal(report)
	}
}

func TestComparePins(t *testing.T) {
	const template = "../deployment/confluent/config/sidecar.json"
	a, err := readComparisonFile(template)
	check(t, err)
	b, err := readComparisonFile(template)
	check(t, err)
	pins := b.Cloud.Pins
	pins[0], pins[1] = pins[1], pins[0]
	if r := compareConfigs(a, b); r.level != unchanged {
		t.Fatal(r)
	}
	pins[0].Version++
	check(t, b.validate())
	if r := compareConfigs(a, b); r.String() != "REVIEW Subscriptions[1].Cloud.Pins\nRESULT REVIEW\n" {
		t.Fatal(r)
	}
}
