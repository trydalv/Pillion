// Run from engine/simulator. This separate module keeps the mock broker and
// its dependency versions out of the real sidecar.
package main

import (
	"context"
	"fmt"
	"github.com/twmb/franz-go/pkg/kfake"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"time"
)

func run() error {
	dir, err := os.MkdirTemp("", "m6-sim-")
	if err != nil {
		return err
	}
	defer os.Remove(dir)
	defer os.Remove(filepath.Join(dir, "busy"))
	defer os.Remove(filepath.Join(dir, "restored"))
	c, err := kfake.NewCluster(kfake.NumBrokers(3),
		kfake.SeedTopics(1, "m6-events", "m6-quarantine", "m6-target", "txn-input"),
		kfake.SeedTopics(7, "compat-transfers"),
		kfake.ListenFn(func(network, address string) (net.Listener, error) {
			_, port, err := net.SplitHostPort(address)
			if err != nil {
				return nil, err
			}
			return net.Listen("tcp4", "127.0.0.1:"+port)
		}))
	if err != nil {
		return err
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "test", "-timeout=5m", "-count=1", "-v", "-run", "^(TestM6Recovery|TestTransactionVisibility|TestCatalogRollback)$", ".")
	cmd.Dir = ".."
	seconds := os.Getenv("M6_SECONDS")
	if seconds == "" {
		seconds = "4"
	}
	cmd.Env = append(os.Environ(), "M6_RUN=1", "TXN_SIMULATOR="+c.ListenAddrs()[0], "M6_SIMULATOR="+c.ListenAddrs()[0], "M6_MARKERS="+dir, "M6_SECONDS="+seconds)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case err := <-done:
			if err == nil {
				return fmt.Errorf("no fault injected")
			}
			return err
		case <-ticker.C:
			if _, err := os.Stat(filepath.Join(dir, "busy")); err != nil {
				continue
			}
			old := c.LeaderFor("m6-events", 0)
			if err := c.MoveTopicPartition("m6-events", 0, (old+1)%3); err != nil {
				return err
			}
			fmt.Printf("SIMULATED_LEADER_CHANGE from=%d to=%d\n", old, c.LeaderFor("m6-events", 0))
			if err := os.WriteFile(filepath.Join(dir, "restored"), []byte("moved"), 0600); err != nil {
				return err
			}
			return <-done
		}
	}
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
