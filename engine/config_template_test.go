package main

import (
	"bytes"
	"os"
	"testing"
)

func TestConfigurationFiles(t *testing.T) {
	for _, tc := range []struct{ file, mode string }{{"local.json", "local"}, {"../deployment/confluent/config/sidecar.json", "confluent"}} {
		b, err := os.ReadFile(tc.file)
		if os.IsNotExist(err) && tc.mode == "confluent" {
			t.Skip("external template checked separately in Docker")
		}
		if err != nil {
			t.Fatal(err)
		}
		c, err := load(bytes.NewReader(b))
		if err != nil || c.Mode != tc.mode {
			t.Fatal(tc.file, err)
		}
		invalid := bytes.Replace(b, []byte(tc.mode), []byte(""), 1)
		if _, err = load(bytes.NewReader(invalid)); err == nil {
			t.Fatal("missing explicit mode")
		}
	}
}
