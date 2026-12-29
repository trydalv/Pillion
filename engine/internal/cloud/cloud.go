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
	"net/http"
	"net/url"
	"os"
	"path/filepath"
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

var ErrConfig = errors.New("invalid cloud endpoint or writer pins")
var errSecret = errors.New("missing or invalid mounted API credentials")
var errSchema = errors.New("registry returned an unexpected schema, version or ID")

func LoadCredentials(dir string) (Credentials, error) {
	var pair Credentials
	for name, dst := range map[string]*string{"key": &pair.Key, "secret": &pair.Secret} {
		f, err := os.Open(filepath.Join(dir, name))
		if err != nil {
			return Credentials{}, errSecret
		}
		b, err := io.ReadAll(io.LimitReader(f, 4097))
		f.Close()
		v := strings.TrimRight(string(b), "\r\n")
		if err != nil || len(b) > 4096 || v == "" || strings.ContainsAny(v, "\r\n\x00 \t") {
			return Credentials{}, errSecret
		}
		*dst = v
	}
	if strings.Contains(pair.Key, ":") {
		return Credentials{}, errSecret
	}
	return pair, nil
}

func (c Config) Validate(topics map[string]bool) error {
	u, err := url.Parse(c.Registry)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.ForceQuery || (u.Path != "" && u.Path != "/") || len(c.Pins) == 0 || len(c.Pins) > 128 {
		return ErrConfig
	}
	covered := map[string]bool{}
	seen := map[[2]string]bool{}
	writers := map[string]string{}
	for _, p := range c.Pins {
		hash, err := hex.DecodeString(p.SHA256)
		k := [2]string{p.Topic, p.Writer}
		if !topics[p.Topic] || p.Writer == "" || p.Subject == "" || p.Subject == "." || p.Subject == ".." || strings.ContainsAny(p.Subject, "/\\") || p.Version <= 0 || err != nil || len(hash) != sha256.Size || seen[k] {
			return ErrConfig
		}
		digest := strings.ToLower(p.SHA256)
		if prior, ok := writers[p.Writer]; ok && prior != digest {
			return ErrConfig
		}
		writers[p.Writer] = digest
		seen[k] = true
		covered[p.Topic] = true
	}
	if len(covered) != len(topics) {
		return ErrConfig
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
			return nil, fmt.Errorf("writer %q: %w", p.Writer, err)
		}
		if out[p.Topic] == nil {
			out[p.Topic] = map[string]uint32{}
		}
		for _, other := range out[p.Topic] {
			if other == id {
				return nil, errSchema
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
		return 0, ErrConfig
	}
	req.SetBasicAuth(auth.Key, auth.Secret)
	req.Header.Set("Accept", "application/vnd.schemaregistry.v1+json")
	res, err := client.Do(req)
	if err != nil {
		return 0, errors.New("registry connection failed")
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("registry HTTP %d", res.StatusCode)
	}
	var doc struct {
		ID                          uint32
		Subject, Schema, SchemaType string
		Version                     int
		References                  []json.RawMessage
	}
	const limit = 1 << 20
	b, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	if err != nil || len(b) > limit || json.Unmarshal(b, &doc) != nil || doc.Subject != p.Subject || doc.Version != p.Version || doc.ID == 0 ||
		(doc.SchemaType != "" && doc.SchemaType != "AVRO") || len(doc.References) != 0 || !json.Valid([]byte(doc.Schema)) {
		return 0, errSchema
	}
	sum := sha256.Sum256([]byte(doc.Schema))
	if !strings.EqualFold(hex.EncodeToString(sum[:]), p.SHA256) {
		return 0, errSchema
	}
	return doc.ID, nil
}
