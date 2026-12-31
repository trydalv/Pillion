// Package cloud loads a bounded, immutable catalog before the sidecar starts.
// It has no Kafka dependencies, so the registry contract can be tested offline.
package cloud

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

type Config struct {
	Registry string
	Pins     []Pin
}

type Pin struct {
	Topic, Writer, Subject string
	Version                int
	SHA256                 string
}

type Credentials struct{ Key, Secret string }

type Catalog map[string]map[string]uint32

var errSecret = errors.New("the API key or secret is empty")

func LoadCredentials(dir string) (Credentials, error) {
	var pair Credentials
	for name, dst := range map[string]*string{"key": &pair.Key, "secret": &pair.Secret} {
		path := filepath.Join(dir, name)
		f, err := os.Open(path)
		if err != nil {
			return Credentials{}, fmt.Errorf("the file %s is missing or cannot be read", path)
		}
		b, err := io.ReadAll(io.LimitReader(f, 4097))
		f.Close()
		v := strings.TrimRight(string(b), "\r\n")
		if err != nil || len(b) > 4096 || v == "" || strings.ContainsAny(v, "\r\n\x00 \t") || name == "key" && strings.Contains(v, ":") {
			return Credentials{}, fmt.Errorf("the file %s is empty, too long or contains a character that is not allowed", path)
		}
		*dst = v
	}
	return pair, nil
}

// Validate says which value to correct. It never repeats the registry address,
// which could contain a password by mistake.
func (c Config) Validate(topics map[string]bool) error {
	u, err := url.Parse(c.Registry)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.ForceQuery || (u.Path != "" && u.Path != "/") {
		return errors.New("Registry must be an https address without a user, a path or parameters")
	}
	if len(c.Pins) == 0 || len(c.Pins) > 128 {
		return fmt.Errorf("Pins has %d entries and needs between 1 and 128", len(c.Pins))
	}
	covered := map[string]bool{}
	seen := map[[2]string]bool{}
	writers := map[string]string{}
	for i, p := range c.Pins {
		hash, err := hex.DecodeString(p.SHA256)
		k := [2]string{p.Topic, p.Writer}
		digest := strings.ToLower(p.SHA256)
		prior, known := writers[p.Writer]
		problem := ""
		switch {
		case !topics[p.Topic]:
			problem = "no destination or subscription has this Topic"
		case p.Writer == "":
			problem = "Writer is missing"
		case p.Subject == "" || p.Subject == "." || p.Subject == ".." || strings.ContainsAny(p.Subject, "/\\"):
			problem = "Subject is missing or contains a slash"
		case p.Version <= 0:
			problem = "Version must be at least 1"
		case err != nil || len(hash) != sha256.Size:
			problem = "SHA256 needs 64 hexadecimal digits"
		case seen[k]:
			problem = "an earlier entry has the same Topic and Writer"
		case known && prior != digest:
			problem = "an earlier entry has another SHA256 for the same Writer"
		}
		if problem != "" {
			return fmt.Errorf("entry %d in Pins, topic %q and writer %q: %s", i+1, p.Topic, p.Writer, problem)
		}
		writers[p.Writer] = digest
		seen[k] = true
		covered[p.Topic] = true
	}
	for _, topic := range slices.Sorted(maps.Keys(topics)) {
		if !covered[topic] {
			return fmt.Errorf("topic %q has no entry in Pins", topic)
		}
	}
	return nil
}

func TLS() *tls.Config { return &tls.Config{MinVersion: tls.VersionTLS12} }

func (c Config) Resolve(ctx context.Context, auth Credentials, topics map[string]bool) (Catalog, error) {
	transport := &http.Transport{TLSClientConfig: TLS()}
	defer transport.CloseIdleConnections()
	return c.resolve(ctx, auth, topics, transport)
}

func (c Config) resolve(ctx context.Context, auth Credentials, topics map[string]bool, transport http.RoundTripper) (Catalog, error) {
	if err := c.Validate(topics); err != nil {
		return nil, err
	}
	if auth.Key == "" || auth.Secret == "" {
		return nil, errSecret
	}
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	out := Catalog{}
	for _, p := range c.Pins {
		id, err := lookup(ctx, client, c.Registry, auth, p)
		if err != nil {
			return nil, fmt.Errorf("writer %q, subject %q, version %d: %w", p.Writer, p.Subject, p.Version, err)
		}
		if out[p.Topic] == nil {
			out[p.Topic] = map[string]uint32{}
		}
		for writer, other := range out[p.Topic] {
			if other == id {
				return nil, fmt.Errorf("the registry has the same schema for the writers %q and %q", writer, p.Writer)
			}
		}
		out[p.Topic][p.Writer] = id
	}
	return out, nil
}

func lookup(ctx context.Context, client *http.Client, base string, auth Credentials, p Pin) (uint32, error) {
	endpoint := fmt.Sprintf("%s/subjects/%s/versions/%d", strings.TrimSuffix(base, "/"), url.PathEscape(p.Subject), p.Version)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return 0, errors.New("the registry address is not valid")
	}
	req.SetBasicAuth(auth.Key, auth.Secret)
	req.Header.Set("Accept", "application/vnd.schemaregistry.v1+json")
	res, err := client.Do(req)
	if err != nil {
		return 0, errors.New("the registry cannot be reached")
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case http.StatusOK:
	case http.StatusUnauthorized, http.StatusForbidden:
		return 0, fmt.Errorf("the registry refused the API key, HTTP %d", res.StatusCode)
	case http.StatusNotFound:
		return 0, errors.New("the registry does not have it, HTTP 404")
	default:
		return 0, fmt.Errorf("the registry answered with HTTP %d", res.StatusCode)
	}
	var doc struct {
		ID                          uint32
		Subject, Schema, SchemaType string
		Version                     int
		References                  []json.RawMessage
	}
	const limit = 1 << 20
	b, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	if err != nil || len(b) > limit || json.Unmarshal(b, &doc) != nil || doc.Subject != p.Subject || doc.Version != p.Version || doc.ID == 0 {
		return 0, errors.New("the registry sent an answer that does not fit")
	}
	if doc.SchemaType != "" && doc.SchemaType != "AVRO" || len(doc.References) != 0 || !json.Valid([]byte(doc.Schema)) {
		return 0, errors.New("only Avro schemas without references are supported")
	}
	sum := sha256.Sum256([]byte(doc.Schema))
	if !strings.EqualFold(hex.EncodeToString(sum[:]), p.SHA256) {
		return 0, errors.New("the schema in the registry differs from the configured SHA256")
	}
	return doc.ID, nil
}
