package main

import (
	"context"
	"net"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
)

// Eight brokers with two partitions each, using the regular engine build.
func TestLeaders(t *testing.T) {
	const brokers = 8
	c, err := kfake.NewCluster(kfake.NumBrokers(brokers), kfake.SeedTopics(2*brokers, "leaders-idle", "leaders-large", "leaders-handover", "leaders-keyed-handover", "leaders-mixed-handover", "leaders-failed-key", "leaders-stopped-key", "leaders-return", "leaders-shutdown", "leaders-outage", "leaders-one-failure", "leaders-stop-failure", "leaders-slow-failure", "leaders-wait"),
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
	for _, topic := range []string{"leaders-idle", "leaders-large", "leaders-handover", "leaders-keyed-handover", "leaders-mixed-handover", "leaders-failed-key", "leaders-stopped-key", "leaders-return", "leaders-shutdown", "leaders-outage", "leaders-one-failure", "leaders-stop-failure", "leaders-slow-failure", "leaders-wait"} {
		for p := range int32(2 * brokers) {
			if err := c.MoveTopicPartition(topic, p, p%brokers); err != nil {
				t.Fatal(err)
			}
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "test", "-race", "-count=1", "-v", "-run", "^(TestIdleLeaders|TestLargeLeaders|TestOrderedHandover|TestKeyedHandover|TestMixedHandover|TestFailedKey|TestStoppedKey|TestReturnUnstarted|TestShutdownReturn|TestOutageStops|TestOneFailureCommitsTheRest|TestStopDuringFailure|TestSlowHandlerDuringFailure|TestFailureWaits)$", ".")
	cmd.Dir = ".."
	cmd.Env = append(os.Environ(), "LEADER_SIMULATOR="+c.ListenAddrs()[0])
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
}
