package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
)

// Only the broker runs in the simulator module. Build the consumer against
// the actual engine's pinned Kafka client and delivery code.
func TestPollMix(t *testing.T) {
	for _, brokers := range []int{1, 3} {
		t.Run(fmt.Sprintf("brokers=%d", brokers), func(t *testing.T) {
			runProbe(t, brokers, "TestOrderedPollMix", "mix-backlog", "mix-hot", "mix-large")
		})
	}
}

func TestLiveCatchUp(t *testing.T) {
	runProbe(t, 1, "TestOrderedCatchUp", "catch-2048", "catch-8", "catch-2")
}

func runProbe(t *testing.T, brokers int, test string, topics ...string) {
	c, err := kfake.NewCluster(kfake.NumBrokers(brokers),
		kfake.SeedTopics(12, topics...),
		kfake.ListenFn(func(_, address string) (net.Listener, error) {
			_, port, err := net.SplitHostPort(address)
			if err != nil {
				return nil, err
			}
			return net.Listen("tcp4", "127.0.0.1:"+port)
		}))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "test", "-tags=pollbench", "-count=1", "-v", "-run", "^"+test+"$", ".")
	cmd.Dir = ".."
	cmd.Env = append(os.Environ(), "POLL_MIX_SIMULATOR="+c.ListenAddrs()[0], fmt.Sprintf("POLL_MIX_BROKERS=%d", brokers))
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
}
