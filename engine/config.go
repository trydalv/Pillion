package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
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
	MetricsListen, OTLP             string
	TraceSample                     float64
	Mode                            string
	Cloud                           *cloud.Config
	Listen, Broker, Catalog, Source string
	Writers                         map[string]uint32
	WriterSHA256                    map[string]string
	Destinations                    map[string]string
	Subscriptions                   map[string]Subscription
	PollRecords                     int
	PageSeconds                     int
}

var badConfig = errors.New("invalid sidecar configuration")

func load(r io.Reader) (Config, error) {
	var c Config
	d := json.NewDecoder(r)
	d.DisallowUnknownFields()
	if d.Decode(&c) != nil || d.Decode(new(any)) != io.EOF {
		return c, badConfig
	}
	host, port, err := net.SplitHostPort(c.Listen)
	n, e := strconv.ParseUint(port, 10, 16)
	if err != nil || !net.ParseIP(host).IsLoopback() || e != nil || n == 0 {
		return c, badConfig
	}
	addresses := map[string]bool{c.Listen: true}
	for _, addr := range []string{c.MetricsListen, c.OTLP} {
		if addr == "" {
			continue
		}
		h, p, err := net.SplitHostPort(addr)
		port, errPort := strconv.ParseUint(p, 10, 16)
		if err != nil || errPort != nil || port == 0 || !net.ParseIP(h).IsLoopback() || addresses[addr] {
			return c, badConfig
		}
		addresses[addr] = true
	}
	if c.TraceSample < 0 || c.TraceSample > 1 || (c.OTLP == "") != (c.TraceSample == 0) {
		return c, badConfig
	}
	broker, service, err := net.SplitHostPort(c.Broker)
	brokerPort, portErr := strconv.ParseUint(service, 10, 16)
	if err != nil || broker == "" || portErr != nil || brokerPort == 0 || strings.ContainsAny(broker, "/ @") || c.Catalog == "" || strings.Contains(c.Catalog, "@sha256:") || c.Source == "" {
		return c, badConfig
	}
	if c.PollRecords < 1 || c.PollRecords > 500 || c.PageSeconds < 1 || c.PageSeconds > 15 {
		return c, badConfig
	}
	ids := map[uint32]bool{}
	for k, id := range c.Writers {
		if k == "" || id == 0 || ids[id] {
			return c, badConfig
		}
		ids[id] = true
	}
	for k, v := range c.Destinations {
		if k == "" || strings.TrimSpace(v) == "" {
			return c, badConfig
		}
	}
	groups := map[string]bool{}
	sinks := map[string]bool{}
	topics := c.topics()
	if len(c.Subscriptions) > 8 || len(c.Destinations)+len(c.Subscriptions) == 0 {
		return c, badConfig
	}
	for k, s := range c.Subscriptions {
		if k == "" || s.Topic == "" || s.Group == "" || groups[s.Group] || (s.Ordering != "partition" && s.Ordering != "key" && s.Ordering != "none") {
			return c, badConfig
		}
		if s.MissingOffset != "" && s.MissingOffset != "earliest" && s.MissingOffset != "stop" {
			return c, badConfig
		}
		if s.OnFailure != "" && s.OnFailure != "stop" && s.OnFailure != "wait" {
			return c, badConfig
		}
		if s.WarnAgeSeconds < 0 || s.WarnAgeSeconds > 315360000 {
			return c, badConfig
		}
		if q := s.QuarantineTopic; q != "" {
			if s.Ordering != "none" || topics[q] || sinks[q] || strings.TrimSpace(q) != q {
				return c, badConfig
			}
			sinks[q] = true
		}
		groups[s.Group] = true
	}
	switch c.Mode {
	case "local":
		if c.Cloud != nil || len(c.Writers) == 0 {
			return c, badConfig
		}
		if c.WriterSHA256 != nil {
			if len(c.WriterSHA256) != len(c.Writers) {
				return c, badConfig
			}
			for ref := range c.Writers {
				hash, err := hex.DecodeString(c.WriterSHA256[ref])
				if err != nil || len(hash) != sha256.Size {
					return c, badConfig
				}
			}
		}
	case "confluent":
		if c.Cloud == nil || c.Writers != nil || c.WriterSHA256 != nil || c.Cloud.Validate(c.topics()) != nil {
			return c, badConfig
		}
	default:
		return c, badConfig
	}
	return c, nil
}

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
