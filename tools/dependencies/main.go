// Command dependencies checks the actual Go package graph and exported SDK metadata.
// Run from this directory. No third-party code is linked into the checker.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

type exception struct {
	Scope, Component, Version, Owner, Approver, Risk, Control, Issue, Review, Expires string
}

type policy struct {
	Engine, Contract, SDKApi, SDKRuntime map[string]int
	Exceptions                           []exception
}

func (p policy) scopes() map[string]map[string]int {
	return map[string]map[string]int{"engine": p.Engine, "contract": p.Contract, "sdkApi": p.SDKApi, "sdkRuntime": p.SDKRuntime}
}

func readPolicy(r io.Reader, now time.Time) (policy, error) {
	var p policy
	d := json.NewDecoder(r)
	d.DisallowUnknownFields()
	if err := d.Decode(&p); err != nil {
		return p, err
	}
	if d.Decode(new(any)) != io.EOF {
		return p, fmt.Errorf("trailing policy data")
	}
	for scope, entries := range p.scopes() {
		if len(entries) == 0 {
			return p, fmt.Errorf("missing register for %s", scope)
		}
		for name, major := range entries {
			if name == "" || major < 0 {
				return p, fmt.Errorf("invalid registration in %s", scope)
			}
		}
	}
	for _, e := range p.Exceptions {
		for _, field := range []string{e.Component, e.Version, e.Owner, e.Approver, e.Risk, e.Control, e.Issue, e.Review} {
			if strings.TrimSpace(field) == "" {
				return p, fmt.Errorf("incomplete exception for %q", e.Component)
			}
		}
		if p.scopes()[e.Scope] == nil {
			return p, fmt.Errorf("unknown exception scope %q", e.Scope)
		}
		until, err := time.Parse(time.DateOnly, e.Expires)
		if err != nil || !now.Before(until) {
			return p, fmt.Errorf("%s exception expired or invalid on %q (UTC), see %s", e.Component, e.Expires, e.Issue)
		}
	}
	return p, nil
}

// Exclude version ranges and snapshots even when someone adds an exception.
var exact = regexp.MustCompile(`^([0-9]+)\.[0-9]+\.[0-9]+(-[a-zA-Z0-9.-]+)?$`)

func (p policy) check(scope, name, version string) error {
	v := version
	if scope == "engine" || scope == "contract" {
		v = strings.TrimPrefix(v, "v")
	}
	parts := exact.FindStringSubmatch(v)
	if parts == nil || strings.Contains(strings.ToUpper(v), "SNAPSHOT") {
		return fmt.Errorf("%s: %s has unpinned or unsupported version %q", scope, name, version)
	}
	major, ok := p.scopes()[scope][name]
	if ok && strconv.Itoa(major) == parts[1] && parts[2] == "" {
		return nil
	}
	for _, e := range p.Exceptions {
		if e.Scope == scope && e.Component == name && e.Version == version {
			fmt.Fprintf(os.Stderr, "Using exception for %s %s until %s, see %s\n", name, version, e.Expires, e.Review)
			return nil
		}
	}
	return fmt.Errorf("%s: %s %s needs dependency review (component, scope or version)", scope, name, version)
}

// Use the same comparison on Windows and in CI. A diff never rewrites the
// approved inventory. Each report has at most one row per scope and module.
func compareInventory(saved string, lines []string) error {
	before := strings.Split(strings.TrimSuffix(strings.ReplaceAll(saved, "\r\n", "\n"), "\n"), "\n")
	if slices.Equal(before, lines) {
		return nil
	}
	var changes strings.Builder
	for _, line := range before {
		if !slices.Contains(lines, line) {
			fmt.Fprintln(&changes, "-", line)
		}
	}
	for _, line := range lines {
		if !slices.Contains(before, line) {
			fmt.Fprintln(&changes, "+", line)
		}
	}
	return fmt.Errorf("inventory differs, review the changes and ordering:\n%s", changes.String())
}

func run() error {
	sdk := flag.String("sdk", "", "check this exported Gradle .module and companion Maven .pom instead of the Go graph")
	check := flag.Bool("check", false, "fail if the inventory differs from the reviewed snapshot")
	flag.Parse()
	if flag.NArg() != 0 {
		return fmt.Errorf("unexpected arguments")
	}
	f, err := os.Open("policy.json")
	if err != nil {
		return err
	}
	defer f.Close()
	p, err := readPolicy(f, time.Now())
	if err != nil {
		return err
	}
	var lines []string
	if *sdk != "" {
		lines, err = p.checkSDK(*sdk)
	} else {
		for _, project := range []struct{ scope, dir string }{{"engine", "../../engine"}, {"contract", "../../contract/go"}} {
			var graph []pkg
			graph, err = listPackages(project.dir)
			if err != nil {
				break
			}
			var entries []string
			entries, err = p.checkGo(project.scope, graph)
			if err != nil {
				break
			}
			lines = append(lines, entries...)
		}
	}
	if err != nil {
		return err
	}
	sort.Strings(lines)
	if *check {
		file := "go.txt"
		if *sdk != "" {
			file = "sdk.txt"
		}
		saved, err := os.ReadFile(file)
		if err != nil {
			return err
		}
		if err := compareInventory(string(saved), lines); err != nil {
			return fmt.Errorf("%s: %w", file, err)
		}
		fmt.Printf("%s matches %d entries\n", file, len(lines))
		return nil
	}
	for _, line := range lines {
		fmt.Println(line)
	}
	return nil
}

func main() {
	log.SetFlags(0)
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
