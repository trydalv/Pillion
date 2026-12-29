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
	for _, scenario := range []string{"ok", "denied", "redirect", "version", "reference", "format", "drift", "oversize", "bad-id", "subject"} {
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
			} else if err == nil || cat != nil || strings.Contains(err.Error(), pair.Secret) {
				t.Fatal("unsafe registry result")
			}
		})
	}
}

func TestValidation(t *testing.T) {
	topics := map[string]bool{"topic": true}
	for _, url := range []string{"http://registry", "https://u:p@registry", "https://registry/path", "https://registry?q=foo"} {
		if fixture(url).Validate(topics) == nil {
			t.Fatal(url)
		}
	}
	c := fixture("https://registry")
	if c.Validate(map[string]bool{"other": true}) == nil {
		t.Fatal("wrong topic")
	}
	c.Pins = append(c.Pins, c.Pins[0])
	if c.Validate(topics) == nil {
		t.Fatal("duplicate")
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
		if _, err := LoadCredentials(dir); err == nil {
			t.Fatal("accepted invalid file")
		}
	}
}
