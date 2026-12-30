package main

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"
)

func current(t *testing.T) policy {
	t.Helper()
	f, err := os.Open("policy.json")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	p, err := readPolicy(f, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestRegisterDocumented(t *testing.T) {
	p := current(t)
	b, err := os.ReadFile("../../docs/project/DEPENDENCIES.md")
	if err != nil {
		t.Fatal(err)
	}
	_, register, _ := strings.Cut(string(b), "## Approved runtime dependencies")
	register, _, _ = strings.Cut(register, "## Tools, tests and indirect dependencies")
	goRegister, sdkRegister, _ := strings.Cut(register, "### Kotlin SDK")
	for scope, entries := range p.scopes() {
		section := goRegister
		if scope == "sdkApi" || scope == "sdkRuntime" {
			section = sdkRegister
		}
		for name := range entries {
			if !strings.Contains(section, "`"+name+"`") {
				t.Errorf("missing %s runtime policy entry for %s", scope, name)
			}
		}
	}
}

func TestAdmission(t *testing.T) {
	p := current(t)
	for _, tc := range []struct {
		scope, name, version string
		allowed              bool
	}{
		{"engine", "github.com/twmb/franz-go", "v1.18.2", true},
		{"engine", "github.com/twmb/franz-go", "v2.0.0", false},
		{"contract", "github.com/twmb/franz-go", "v1.18.2", false},
		{"engine", "github.com/twmb/franz-go/fork", "v1.18.1", false},
		{"engine", "github.com/twmb/franz-go", "v1.19.0-rc.1", false},
		{"sdkApi", "org.apache.avro:avro", "1.12.1", true},
		{"sdkApi", "org.apache.avro:avro", "1.12.+", false},
		{"sdkApi", "org.apache.avro:avro", "1.12.1-SNAPSHOT", false},
		{"sdkApi", "io.grpc:grpc-stub", "1.71.0", false},
	} {
		if err := p.check(tc.scope, tc.name, tc.version); (err == nil) != tc.allowed {
			t.Errorf("unexpected result for %+v: %v", tc, err)
		}
	}
}

func TestInventory(t *testing.T) {
	const old = "engine indirect example.invalid/fixture v1.2.3"
	const next = "engine indirect example.invalid/fixture v1.2.4"
	if err := compareInventory(old+"\r\n", []string{old}); err != nil {
		t.Fatal(err)
	}
	if err := compareInventory(old+"\n", []string{next}); err == nil ||
		!strings.Contains(err.Error(), "- "+old) || !strings.Contains(err.Error(), "+ "+next) {
		t.Fatalf("expected both sides of indirect dependency update, got %v", err)
	}
}

func TestExceptions(t *testing.T) {
	p := current(t)
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	p.Exceptions = []exception{{
		Scope: "engine", Component: "example.invalid/fixture", Version: "v1.2.3",
		Owner: "test", Approver: "reviewer", Risk: "fixture", Control: "test only",
		Issue: "1", Review: "2", Expires: "2026-12-30",
	}}
	parse := func(at time.Time) error {
		data, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		_, err = readPolicy(strings.NewReader(string(data)), at)
		return err
	}
	if err := parse(now); err != nil {
		t.Fatal(err)
	}
	if p.check("engine", "example.invalid/fixture", "v1.2.3") != nil ||
		p.check("contract", "example.invalid/fixture", "v1.2.3") == nil ||
		p.check("engine", "example.invalid/fixture", "v1.2.4") == nil {
		t.Fatal("exception must match exactly")
	}
	if parse(now.Add(12*time.Hour)) == nil {
		t.Fatal("expiry did not stop check at midnight UTC")
	}
	p.Exceptions[0].Approver = ""
	if parse(now) == nil {
		t.Fatal("accepted incomplete exception")
	}
}

func TestGoGraph(t *testing.T) {
	p := current(t)
	root := pkg{ImportPath: engine, Module: &module{Path: engine, Main: true}}
	grpc := pkg{ImportPath: "google.golang.org/grpc", Module: &module{Path: "google.golang.org/grpc", Version: "v1.71.0"}}
	// An indirect module may be needed by an exporter. Importing it from
	// production code requires a separate review, even if tests already use it.
	receiver := pkg{ImportPath: "go.opentelemetry.io/proto/otlp/collector/trace/v1", Module: &module{Path: "go.opentelemetry.io/proto/otlp", Version: "v1.5.0"}}
	root.Imports = []string{grpc.ImportPath}
	graph := []pkg{root, grpc, receiver}
	if _, err := p.checkGo("engine", graph); err != nil {
		t.Fatal(err)
	}
	graph[0].Imports = []string{receiver.ImportPath}
	if _, err := p.checkGo("engine", graph); err == nil {
		t.Fatal("test receiver in runtime")
	}
	graph[0].Imports = []string{grpc.ImportPath}
	scheduler := pkg{ImportPath: engine + "/internal/delivery", Module: root.Module, Deps: []string{grpc.ImportPath}}
	if _, err := p.checkGo("engine", append(graph, scheduler)); err == nil {
		t.Fatal("hidden scheduler dependency")
	}
	grpc.Module.Replace = &module{Path: "../fork"}
	if _, err := p.checkGo("engine", graph); err == nil {
		t.Fatal("unreviewed replacement")
	}
}

func TestPublishedSDK(t *testing.T) {
	p := current(t)
	const api = `{"group":"org.apache.avro","module":"avro","version":{"requires":"1.12.0"}}`
	const runtime = `{"group":"io.grpc","module":"grpc-stub","version":{"requires":"1.71.0"}}`
	const data = `{"component":{"group":"com.github.trydalv","module":"pillion-kotlin","version":"1"},"variants":[{"name":"apiElements","dependencies":[` + api + `]}, {"name":"runtimeElements","dependencies":[` + api + "," + runtime + `]}]}`
	const metadata = `<project><groupId>com.github.trydalv</groupId><artifactId>pillion-kotlin</artifactId><version>1</version>
 <dependencies><dependency><groupId>org.apache.avro</groupId><artifactId>avro</artifactId><version>1.12.0</version><scope>compile</scope></dependency>
 <dependency><groupId>io.grpc</groupId><artifactId>grpc-stub</artifactId><version>1.71.0</version><scope>runtime</scope></dependency></dependencies></project>`
	if _, err := p.checkPublication([]byte(data), []byte(metadata)); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []string{
		strings.Replace(data, api, api+","+runtime, 1),
		strings.ReplaceAll(data, "io.grpc", "example.invalid"),
		strings.ReplaceAll(data, "runtimeElements", "unreviewed"),
		strings.ReplaceAll(data, "1.71.0", "1.72.0"),
	} {
		if _, err := p.checkPublication([]byte(invalid), []byte(metadata)); err == nil {
			t.Error("accepted invalid SDK publication")
		}
	}
}
