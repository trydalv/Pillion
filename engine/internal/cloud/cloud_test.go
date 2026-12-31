package cloud

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func fixture(endpoint string) Config {
	return Config{Registry: endpoint, Pins: []Pin{{Topic: "topic", Writer: "v1", Subject: "test-value", Version: 3, SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(`"long"`)))}}}
}
func TestResolve(t *testing.T) {
	topics := map[string]bool{"topic": true}
	pair := Credentials{"test-user", "test-pass"}
	for scenario, want := range map[string]string{"ok": "", "denied": "refused the API key, HTTP 401", "absent": "HTTP 404", "redirect": "HTTP 302",
		"version": "does not fit", "reference": "only Avro schemas without references", "format": "only Avro schemas without references",
		"drift": "differs from the configured SHA256", "oversize": "does not fit", "bad-id": "does not fit", "subject": "does not fit"} {
		t.Run(scenario, func(t *testing.T) {
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				user, pass, ok := r.BasicAuth()
				if !ok || user != pair.Key || pass != pair.Secret || r.Method != "GET" || r.URL.Path != "/subjects/test-value/versions/3" {
					t.Error("unexpected request")
					w.WriteHeader(400)
					return
				}
				doc := map[string]any{"subject": "test-value", "version": 3, "schema": `"long"`, "id": 41}
				switch scenario {
				case "denied":
					http.Error(w, pair.Secret, 401)
					return
				case "absent":
					http.NotFound(w, r)
					return
				case "redirect":
					http.Redirect(w, r, "/unsafe", 302)
					return
				case "version":
					doc["version"] = 2
				case "subject":
					doc["subject"] = "another-value"
				case "reference":
					doc["references"] = []any{map[string]string{"name": "other"}}
				case "format":
					doc["schemaType"] = "JSON"
				case "drift":
					doc["schema"] = `"string"`
				case "oversize":
					doc["schema"] = strings.Repeat("a", 1<<20)
				case "bad-id":
					doc["id"] = 0
				}
				json.NewEncoder(w).Encode(doc)
			}))
			defer srv.Close()
			c := fixture(srv.URL)
			cat, err := c.resolve(context.Background(), pair, topics, srv.Client().Transport)
			if scenario == "ok" {
				if err != nil || cat["topic"]["v1"] != 41 {
					t.Fatal(err)
				}
				if _, err := c.Resolve(context.Background(), pair, topics); err == nil {
					t.Fatal("trusted self-signed endpoint")
				}
				srv.Close()
				if cat["topic"]["v1"] != 41 {
					t.Fatal("lost cached mapping")
				}
			} else if err == nil || cat != nil || strings.Contains(err.Error(), pair.Secret) || !strings.Contains(err.Error(), want) ||
				!strings.HasPrefix(err.Error(), `writer "v1", subject "test-value", version 3: `) {
				t.Fatal("unsafe or unclear registry result", err)
			}
		})
	}
}

func TestValidation(t *testing.T) {
	topics := map[string]bool{"topic": true}
	for _, url := range []string{"http://registry", "https://u:p@registry", "https://registry/path", "https://registry?q=foo"} {
		if err := fixture(url).Validate(topics); err == nil || strings.Contains(err.Error(), "u:p") {
			t.Fatal(url, err)
		}
	}
	for want, change := range map[string]func(*Config){
		"Pins has 0 entries": func(c *Config) { c.Pins = nil },
		`entry 1 in Pins, topic "other" and writer "v1": no destination or subscription has this Topic`: func(c *Config) { c.Pins[0].Topic = "other" },
		"Writer is missing":                      func(c *Config) { c.Pins[0].Writer = "" },
		"Subject is missing or contains a slash": func(c *Config) { c.Pins[0].Subject = "a/b" },
		"Version must be at least 1":             func(c *Config) { c.Pins[0].Version = 0 },
		"SHA256 needs 64 hexadecimal digits":     func(c *Config) { c.Pins[0].SHA256 = "ab" },
		"entry 2 in Pins":                        func(c *Config) { c.Pins = append(c.Pins, c.Pins[0]) },
		`topic "second" has no entry in Pins`:    func(c *Config) { topics["second"] = true },
	} {
		c := fixture("https://registry")
		change(&c)
		if err := c.Validate(topics); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("want %q, got %v", want, err)
		}
		delete(topics, "second")
	}
}
func TestMountedFiles(t *testing.T) {
	dir := t.TempDir()
	if _, err := LoadCredentials(dir); err == nil {
		t.Fatal("missing")
	}
	for _, name := range []string{"key", "secret"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("fixture-"+name+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	auth, err := LoadCredentials(dir)
	if err != nil || auth.Key != "fixture-key" || auth.Secret != "fixture-secret" {
		t.Fatal("bad mount")
	}
	for _, v := range []string{"", "a\nb", "bad\x00", strings.Repeat("a", 4097)} {
		if err := os.WriteFile(filepath.Join(dir, "secret"), []byte(v), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadCredentials(dir); err == nil || !strings.Contains(err.Error(), filepath.Join(dir, "secret")) {
			t.Fatal("accepted invalid file, or does not name it", err)
		}
	}
}
