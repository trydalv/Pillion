package main

import (
	"context"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
)

var leaderTopics = []string{"leaders-idle", "leaders-quiet-handover", "leaders-large", "leaders-handover", "leaders-keyed-handover", "leaders-mixed-handover", "leaders-failed-key", "leaders-stopped-key", "leaders-return", "leaders-shutdown", "leaders-outage", "leaders-one-failure", "leaders-stop-failure", "leaders-slow-failure", "leaders-wait", "leaders-publishers", "leaders-unfinished", "leaders-unfinished-pages", "leaders-last-moment", "leaders-slow-others", "leaders-progress", "leaders-missing-app", "leaders-large-reject", "leaders-quarantine", "leaders-too-large", "leaders-too-large-by-1", "leaders-too-large-twice", "leaders-too-large-key"}

// Eight brokers with two partitions each, using the regular engine build.
func TestLeaders(t *testing.T) {
	const brokers = 8
	c, err := kfake.NewCluster(kfake.NumBrokers(brokers), kfake.SeedTopics(2*brokers, leaderTopics...),
		kfake.ListenFn(loopback))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, topic := range leaderTopics {
		for p := range int32(2 * brokers) {
			if err := c.MoveTopicPartition(topic, p, p%brokers); err != nil {
				t.Fatal(err)
			}
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "test", "-race", "-count=1", "-v", "-run", "^(TestIdleLeaders|TestQuietHandover|TestLargeLeaders|TestOrderedHandover|TestKeyedHandover|TestMixedHandover|TestFailedKey|TestStoppedKey|TestReturnUnstarted|TestShutdownReturn|TestOutageStops|TestOneFailureCommitsTheRest|TestStopDuringFailure|TestSlowHandlerDuringFailure|TestFailureWaits|TestAddedPartitions|TestManyPublishers|TestPublisherLimit|TestUnfinishedEvent|TestEveryFailureCounts|TestSlowProgress|TestMissingApplication|TestQuarantineImpossible|TestTooLargeEvent)$", ".")
	cmd.Dir = ".."
	cmd.Env = append(os.Environ(), "LEADER_SIMULATOR="+c.ListenAddrs()[0])
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
}
