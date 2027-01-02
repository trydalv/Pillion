package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/trydalv/kafka-tcp-sidecar/engine/internal/cloud"
)

type Subscription struct {
	Topic, Group, Ordering string
	QuarantineTopic        string
	MissingOffset          string
	OnFailure              string // "stop", the default, or "wait"
	WarnAgeSeconds         int
}
type Config struct {
	MetricsListen, OTLP, OTLPCAFile string
	TraceSample                     float64
	Mode                            string
	Cloud                           *cloud.Config
	Listen, Broker, Catalog, Source string
	OpenToNetwork                   bool
	Writers                         map[string]uint32
	WriterSHA256                    map[string]string
	Destinations                    map[string]string
	Subscriptions                   map[string]Subscription
	PollRecords                     int
	PageSeconds                     int
}

var badConfig = errors.New("invalid sidecar configuration")

// wrong names the setting to correct. The text reaches the log, so it never
// repeats an address, which could contain a password by mistake.
func wrong(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{badConfig}, args...)...)
}

func load(r io.Reader) (Config, error) {
	var c Config
	b, err := io.ReadAll(r)
	if err != nil {
		return c, wrong("the file cannot be read")
	}
	// This reader refuses a name that is there twice. The letter case does not matter.
	d := jsontext.NewDecoder(bytes.NewReader(b))
	if err := json.UnmarshalDecode(d, &c, json.RejectUnknownMembers(true), json.MatchCaseInsensitiveNames(true)); err != nil {
		return c, wrong("%s", jsonProblem(b, err))
	}
	if _, err := d.ReadToken(); err != io.EOF {
		return c, wrong("there is more text after the closing brace")
	}
	return c, c.validate()
}

// jsonProblem repeats names and numbers from the file, but no texts.
func jsonProblem(b []byte, err error) string {
	var syntax *jsontext.SyntacticError
	var value *json.SemanticError
	line := func(offset int64) int { return 1 + bytes.Count(b[:min(offset, int64(len(b)))], []byte("\n")) }
	name := func(p jsontext.Pointer) string { return strings.Join(slices.Collect(p.Tokens()), ".") }
	switch {
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return "the file ends too early"
	case errors.As(err, &syntax) && syntax.Err == jsontext.ErrDuplicateName:
		return fmt.Sprintf("%s is there twice, the second time on line %d", name(syntax.JSONPointer), line(syntax.ByteOffset))
	case errors.As(err, &syntax):
		return fmt.Sprintf("%v, on line %d", syntax.Err, line(syntax.ByteOffset))
	case !errors.As(err, &value) || value.JSONPointer == "":
		return "the file must contain one JSON object"
	case value.Err == json.ErrUnknownName:
		return fmt.Sprintf("unknown field %q, on line %d", name(value.JSONPointer), line(value.ByteOffset))
	}
	kind := value.JSONKind.String()
	switch value.JSONKind {
	case '{':
		kind = "object"
	case '[':
		kind = "array"
	case '0':
		kind = strings.TrimSpace("number " + string(value.JSONValue))
	}
	return fmt.Sprintf("%s has the wrong type, %s", name(value.JSONPointer), kind)
}

// validate reports the first problem. Names go in order, so that the same file
// always gives the same answer.
func (c Config) validate() error {
	if c.OpenToNetwork && c.Mode != "local" {
		return wrong("OpenToNetwork needs Mode local, because anyone who reaches the sidecar could use it")
	}
	addresses := map[string]string{}
	for _, a := range [][2]string{{"Listen", c.Listen}, {"MetricsListen", c.MetricsListen}, {"OTLP", c.OTLP}} {
		name, address := a[0], a[1]
		if address == "" && name != "Listen" {
			continue
		}
		host, ok := hostPort(address)
		ip := net.ParseIP(host)
		switch {
		// Messaging has no sign-in, so only the pod's own containers may reach it. On a
		// developer's computer, the application can run outside the sidecar's container.
		case name == "Listen" && (!ok || ip == nil || !ip.IsLoopback() && !c.OpenToNetwork):
			if c.Mode == "local" {
				return wrong("Listen must be a loopback IP address with a port, such as 127.0.0.1:7000. Another IP address, such as 0.0.0.0:7000, needs OpenToNetwork")
			}
			return wrong("Listen must be a loopback IP address with a port, such as 127.0.0.1:7000")
		case name == "MetricsListen" && (!ok || ip == nil):
			return wrong("MetricsListen must be an IP address with a port, such as 0.0.0.0:9464")
		case name == "OTLP" && (!ok || host == "" || ip.IsUnspecified() || strings.ContainsAny(host, "/ @")):
			return wrong("OTLP must be one host name or IP address with a port, without a scheme or a user")
		}
		if name == "MetricsListen" {
			// An address for all networks covers the others as well.
			_, port, _ := net.SplitHostPort(address)
			if host, listen, _ := net.SplitHostPort(c.Listen); port == listen && (ip.IsUnspecified() || net.ParseIP(host).IsUnspecified()) {
				return wrong("Listen and MetricsListen have the same port")
			}
		}
		if other, used := addresses[address]; used {
			return wrong("%s and %s have the same address", other, name)
		}
		addresses[address] = name
	}
	if c.TraceSample < 0 || c.TraceSample > 1 {
		return wrong("TraceSample must be between 0 and 1")
	}
	if (c.OTLP == "") != (c.TraceSample == 0) {
		return wrong("OTLP and TraceSample need each other")
	}
	if c.OTLPCAFile != "" && (c.OTLP == "" || c.localTraces()) {
		return wrong("OTLPCAFile needs an OTLP address outside the pod")
	}
	if host, ok := hostPort(c.Broker); !ok || host == "" || strings.ContainsAny(host, "/ @") {
		return wrong("Broker must be one host name with a port, without a scheme or a user")
	}
	if c.Catalog == "" || strings.Contains(c.Catalog, "@sha256:") {
		return wrong("Catalog must be a name without a checksum, which the sidecar adds itself")
	}
	if c.Source == "" {
		return wrong("Source is missing")
	}
	if c.PollRecords < 1 || c.PollRecords > 500 {
		return wrong("PollRecords is %d and must be between 1 and 500", c.PollRecords)
	}
	if c.PageSeconds < 1 || c.PageSeconds > 15 {
		return wrong("PageSeconds is %d and must be between 1 and 15", c.PageSeconds)
	}
	ids := map[uint32]string{}
	for _, name := range names(c.Writers) {
		id := c.Writers[name]
		if name == "" || id == 0 {
			return wrong("writer %q in Writers needs a name and a schema ID above 0", name)
		}
		if other, used := ids[id]; used {
			return wrong("the writers %q and %q have the same schema ID", other, name)
		}
		ids[id] = name
	}
	if len(c.Destinations)+len(c.Subscriptions) == 0 {
		return wrong("Destinations and Subscriptions are both empty")
	}
	for _, name := range names(c.Destinations) {
		if name == "" || strings.TrimSpace(c.Destinations[name]) == "" {
			return wrong("destination %q needs a name and a topic", name)
		}
	}
	if err := c.subscriptions(); err != nil {
		return err
	}
	return c.mode()
}

// Both the consumer and offline comparison must apply the same mode default.
func (c Config) stopOnMissingOffset(sub Subscription) bool {
	return sub.MissingOffset == "stop" || sub.MissingOffset == "" && c.Mode == "confluent"
}

func (c Config) subscriptions() error {
	if len(c.Subscriptions) > 8 {
		return wrong("%d subscriptions are configured, and 8 is the limit", len(c.Subscriptions))
	}
	topics, groups, sinks := c.topics(), map[string]string{}, map[string]string{}
	for _, name := range names(c.Subscriptions) {
		s := c.Subscriptions[name]
		if name == "" || s.Topic == "" || s.Group == "" {
			return wrong("subscription %q needs a name, a Topic and a Group", name)
		}
		if other, used := groups[s.Group]; used {
			return wrong("the subscriptions %q and %q have the same Group", other, name)
		}
		groups[s.Group] = name
		switch s.Ordering {
		case "none", "key", "partition":
		default:
			return wrong("subscription %q: Ordering must be none, key or partition", name)
		}
		switch s.MissingOffset {
		case "", "stop", "earliest":
		default:
			return wrong("subscription %q: MissingOffset must be stop or earliest", name)
		}
		switch s.OnFailure {
		case "", "stop", "wait":
		default:
			return wrong("subscription %q: OnFailure must be stop or wait", name)
		}
		if s.WarnAgeSeconds < 0 || s.WarnAgeSeconds > 315360000 {
			return wrong("subscription %q: WarnAgeSeconds must be between 0 and 315360000", name)
		}
		if q := s.QuarantineTopic; q != "" {
			if s.Ordering != "none" {
				return wrong("subscription %q: QuarantineTopic needs Ordering none, because the other orders never skip an event", name)
			}
			if strings.TrimSpace(q) != q {
				return wrong("subscription %q: QuarantineTopic starts or ends with a space", name)
			}
			if other, used := sinks[q]; used {
				return wrong("the subscriptions %q and %q have the same QuarantineTopic", other, name)
			}
			if topics[q] {
				return wrong("subscription %q: QuarantineTopic is also a topic for ordinary events", name)
			}
			sinks[q] = name
		}
	}
	return nil
}

func (c Config) mode() error {
	switch c.Mode {
	case "local":
		if c.Cloud != nil {
			return wrong("Cloud needs Mode confluent")
		}
		if len(c.Writers) == 0 {
			return wrong("Writers is missing")
		}
		if c.WriterSHA256 == nil {
			return nil
		}
		for _, name := range names(c.Writers) {
			if hash, err := hex.DecodeString(c.WriterSHA256[name]); err != nil || len(hash) != sha256.Size {
				return wrong("WriterSHA256 needs 64 hexadecimal digits for writer %q", name)
			}
		}
		if len(c.WriterSHA256) != len(c.Writers) {
			return wrong("WriterSHA256 has a writer that Writers does not have")
		}
		return nil
	case "confluent":
		if c.Writers != nil || c.WriterSHA256 != nil {
			return wrong("Writers and WriterSHA256 need Mode local")
		}
		if c.Cloud == nil {
			return wrong("Mode confluent needs Cloud")
		}
		if err := c.Cloud.Validate(c.topics()); err != nil {
			return wrong("Cloud: %v", err)
		}
		return nil
	}
	return wrong("Mode must be local or confluent")
}

// localTraces tells whether the collector is in the same pod.
func (c Config) localTraces() bool {
	host, _ := hostPort(c.OTLP)
	return net.ParseIP(host).IsLoopback()
}

func hostPort(address string) (string, bool) {
	host, port, err := net.SplitHostPort(address)
	n, portErr := strconv.ParseUint(port, 10, 16)
	return host, err == nil && portErr == nil && n > 0
}

func names[V any](m map[string]V) []string { return slices.Sorted(maps.Keys(m)) }

// The wire catalog ID binds the logical name to a topic's complete writer
// set. Sort ASCII lines so both Go and JVM clients use the same byte order.
func (c Config) catalogID(topic string) string {
	if c.Mode == "local" && c.WriterSHA256 == nil {
		return c.Catalog // Unpinned local fixtures only.
	}
	var lines []string
	add := func(ref, digest string) {
		lines = append(lines, hex.EncodeToString([]byte(ref))+"="+strings.ToLower(digest)+"\n")
	}
	if c.Mode == "confluent" {
		for _, pin := range c.Cloud.Pins {
			if pin.Topic == topic {
				add(pin.Writer, pin.SHA256)
			}
		}
	} else {
		for ref, digest := range c.WriterSHA256 {
			add(ref, digest)
		}
	}
	sort.Strings(lines)
	sum := sha256.Sum256([]byte(strings.Join(lines, "")))
	return c.Catalog + "@sha256:" + hex.EncodeToString(sum[:])
}
func (c Config) deadline() time.Duration { return time.Duration(c.PageSeconds) * time.Second }

func (c Config) topics() map[string]bool {
	out := map[string]bool{}
	for _, topic := range c.Destinations {
		out[topic] = true
	}
	for _, sub := range c.Subscriptions {
		out[sub.Topic] = true
	}
	return out
}
