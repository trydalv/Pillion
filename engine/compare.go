package main

import (
	"bytes"
	"fmt"
	"io"
	"maps"
	"os"
	"strings"

	"github.com/trydalv/kafka-tcp-sidecar/engine/internal/cloud"
)

// Compare rendered files with this binary's rules. No clients, environment
// credentials or external lookups. Even parser errors can contain input text.
func compareFiles(paths []string, requireCloud bool, out io.Writer) bool {
	if len(paths) != 2 {
		fmt.Fprintln(out, "INVALID: expected current and proposed configuration files")
		return false
	}
	var pair [2]Config
	for i, path := range paths {
		c, err := readComparisonFile(path)
		if err != nil || requireCloud && c.Mode != "confluent" {
			fmt.Fprintf(out, "INVALID: check the %s configuration separately\n", [2]string{"current", "proposed"}[i])
			return false
		}
		pair[i] = c
	}
	report := compareConfigs(pair[0], pair[1])
	_, err := fmt.Fprint(out, report.String())
	return err == nil && report.level <= tuning
}

func readComparisonFile(path string) (Config, error) {
	const limit = 4 << 20
	f, err := os.Open(path)
	if err != nil {
		return Config{}, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return Config{}, err
	}
	if len(b) > limit {
		return Config{}, badConfig
	}
	return load(bytes.NewReader(b))
}

type changeLevel int

const (
	unchanged changeLevel = iota
	tuning
	review
	migration
)

func (l changeLevel) String() string {
	return [...]string{"UNCHANGED", "TUNING", "REVIEW", "MIGRATION"}[l]
}

type comparison struct {
	level changeLevel
	count int
	lines strings.Builder
}

const maxDetails = 64

func (r *comparison) add(changed bool, level changeLevel, field string) {
	if !changed {
		return
	}
	r.level = max(r.level, level)
	r.count++
	if r.count <= maxDetails {
		fmt.Fprintf(&r.lines, "%s %s\n", level, field)
	}
}

func (r *comparison) String() string {
	result := r.lines.String()
	if r.count > maxDetails {
		result += fmt.Sprintf("... %d more changes\n", r.count-maxDetails)
	}
	return result + "RESULT " + r.level.String() + "\n"
}

func stopDefault(value string) string {
	if value == "" {
		return "stop"
	}
	return value
}

// Input names are arbitrary strings. Use one-based positions in the sorted
// union of binding names so even a malformed name cannot escape to CI logs.
func bindingNames[T any](a, b map[string]T) []string {
	union := make(map[string]bool)
	for name := range a {
		union[name] = true
	}
	for name := range b {
		union[name] = true
	}
	return names(union)
}

type topicPins map[string]cloud.Pin

func pinSets(c Config) map[string]topicPins {
	sets := make(map[string]topicPins)
	if c.Cloud != nil {
		for _, p := range c.Cloud.Pins {
			p.SHA256 = strings.ToLower(p.SHA256)
			if sets[p.Topic] == nil {
				sets[p.Topic] = make(topicPins)
			}
			sets[p.Topic][p.Writer] = p
		}
	}
	return sets
}

func compareConfigs(a, b Config) *comparison {
	r := new(comparison)
	r.add(a.Mode != b.Mode, migration, "Mode")
	r.add(a.Source != b.Source, migration, "Source")
	r.add(a.Broker != b.Broker, review, "Broker: verify cluster identity before rollout")
	r.add(a.Listen != b.Listen, review, "Listen")
	r.add(a.OpenToNetwork != b.OpenToNetwork, review, "OpenToNetwork")
	r.add(a.MetricsListen != b.MetricsListen, review, "MetricsListen")
	r.add(a.OTLP != b.OTLP, review, "OTLP")
	r.add(a.OTLPCAFile != b.OTLPCAFile, review, "OTLPCAFile")
	r.add(a.TraceSample != b.TraceSample, review, "TraceSample")
	r.add(a.PollRecords != b.PollRecords, tuning, "PollRecords")
	r.add(a.PageSeconds != b.PageSeconds, tuning, "PageSeconds")
	r.add(a.Catalog != b.Catalog, review, "Catalog: review all bindings")
	r.add(!maps.Equal(a.Writers, b.Writers), review, "Writers: review all bindings")
	r.add(!maps.EqualFunc(a.WriterSHA256, b.WriterSHA256, strings.EqualFold), review, "WriterSHA256: review all bindings")
	if a.Cloud != nil && b.Cloud != nil {
		r.add(a.Cloud.Registry != b.Cloud.Registry, review, "Cloud.Registry: verify schema identities")
	}
	before, after := pinSets(a), pinSets(b)
	binding := func(path string, oldOK, newOK bool, oldTopic, newTopic string) {
		switch {
		case !oldOK:
			r.add(true, review, path+" added")
		case !newOK:
			r.add(true, migration, path+" removed")
		case oldTopic != newTopic:
			r.add(true, migration, path+".Topic")
		}
		r.add(!maps.Equal(before[oldTopic], after[newTopic]), review, path+".Cloud.Pins")
	}
	for i, name := range bindingNames(a.Destinations, b.Destinations) {
		old, ok := a.Destinations[name]
		next, exists := b.Destinations[name]
		binding(fmt.Sprintf("Destinations[%d]", i+1), ok, exists, old, next)
	}
	for i, name := range bindingNames(a.Subscriptions, b.Subscriptions) {
		old, ok := a.Subscriptions[name]
		next, exists := b.Subscriptions[name]
		path := fmt.Sprintf("Subscriptions[%d]", i+1)
		binding(path, ok, exists, old.Topic, next.Topic)
		if !ok || !exists {
			continue
		}
		r.add(old.Group != next.Group, migration, path+".Group")
		r.add(old.QuarantineTopic != next.QuarantineTopic, migration, path+".QuarantineTopic")
		r.add(old.Ordering != next.Ordering, review, path+".Ordering")
		r.add(stopDefault(old.MissingOffset) != stopDefault(next.MissingOffset), review, path+".MissingOffset")
		r.add(stopDefault(old.OnFailure) != stopDefault(next.OnFailure), review, path+".OnFailure")
		r.add(old.WarnAgeSeconds != next.WarnAgeSeconds, review, path+".WarnAgeSeconds")
	}
	return r
}
