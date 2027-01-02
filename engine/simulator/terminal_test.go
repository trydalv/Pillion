package main

import (
	"context"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
)

// One broker puts both partitions in a single fetch. Exercise the real RPC,
// consumer and offset paths without depending on a Docker host.
func TestCombinedFailures(t *testing.T) {
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.ListenFn(loopback),
		kfake.SeedTopics(2, "terminal-commit", "terminal-quarantine", "terminal-target", "terminal-handoff"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "test", "-count=1", "-v", "-run", "^(TestTerminalStream|TestEffectBeforeAck)$", ".")
	cmd.Dir = ".."
	cmd.Env = append(os.Environ(), "LEADER_SIMULATOR="+c.ListenAddrs()[0])
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
}
