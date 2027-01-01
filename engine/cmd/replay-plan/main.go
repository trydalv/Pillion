// Command replay-plan validates one approved recovery scope offline. It never
// opens a connection, changes offsets or writes the original event to stdout.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/trydalv/kafka-tcp-sidecar/contract/session"
)

type scope struct {
	subscription, group, topic, target, catalog string
	partition, offset                           int64
}

type envelope struct {
	Version                             int
	Subscription, Group, Topic          string
	Partition                           int32
	Offset                              int64
	Timestamp                           time.Time
	Source, ID, Writer, Catalog, Reason string
	Attempts                            int
	Key, Value                          []byte
	Headers                             []struct {
		Key   string
		Value []byte
	}
}

var invalid = errors.New("invalid quarantine input, conflicting copies or scope mismatch")

func preview(s scope, r io.Reader) (int, error) {
	if s.topic == "" || s.group == "" || s.target == "" || s.subscription == "" || s.catalog == "" || s.partition < 0 || s.offset < 0 || s.target == s.topic {
		return 0, invalid
	}
	const limit = 16 << 20
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil || len(data) > limit {
		return 0, invalid
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	var first []byte
	copies := 0
	for {
		var e envelope
		err := d.Decode(&e)
		if err == io.EOF {
			break
		}
		if err != nil || e.Version != 1 || e.Subscription != s.subscription || e.Group != s.group || e.Topic != s.topic ||
			int64(e.Partition) != s.partition || e.Offset != s.offset || e.Catalog != s.catalog || e.ID == "" || e.Source == "" ||
			e.Reason != "HANDLER_REJECTED" || e.Timestamp.IsZero() || e.Attempts < 1 {
			return 0, invalid
		}
		if _, _, err := session.Unframe(e.Value); err != nil || (e.Value == nil) != (e.Writer == "") {
			return 0, invalid
		}
		ids, sources := 0, 0
		for _, h := range e.Headers {
			switch h.Key {
			case "sidecar.event-id":
				ids++
				if string(h.Value) != e.ID {
					return 0, invalid
				}
			case "sidecar.source":
				sources++
				if string(h.Value) != e.Source {
					return 0, invalid
				}
			}
		}
		// An event from another application has neither header. Its ID ends with its place.
		if ids == 0 && sources == 0 && e.Source == "kafka" && strings.HasSuffix(e.ID, fmt.Sprintf("/%d/%d", e.Partition, e.Offset)) {
			ids, sources = 1, 1
		}
		if ids != 1 || sources != 1 {
			return 0, invalid
		}
		// Attempts can differ across crashes. All original data must agree.
		e.Attempts = 0
		canonical, err := json.Marshal(e)
		if err != nil || first != nil && !bytes.Equal(first, canonical) {
			return 0, invalid
		}
		first = canonical
		copies++
	}
	if copies == 0 {
		return 0, invalid
	}
	return copies, nil
}
func main() {
	var s scope
	flag.StringVar(&s.subscription, "subscription", "", "logical subscription")
	flag.StringVar(&s.group, "group", "", "source group")
	flag.StringVar(&s.topic, "topic", "", "original topic")
	flag.StringVar(&s.target, "target", "", "dedicated recovery topic")
	flag.StringVar(&s.catalog, "catalog", "", "expected catalog")
	flag.Int64Var(&s.partition, "partition", -1, "original partition")
	flag.Int64Var(&s.offset, "offset", -1, "original offset")
	flag.Parse()
	copies, err := preview(s, os.Stdin)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("preview_only copies=%d unique=1 replayed=0 target=%q\n", copies, s.target)
}
