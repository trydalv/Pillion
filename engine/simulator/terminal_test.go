package main

import (
	"context"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Exercise the real RPC, consumer and offset paths without depending on a Docker
// host. TestTerminalStream needs events of both partitions in one page. One broker
// leads both, so one fetch can return them together, but only if it asks for both.
func TestCombinedFailures(t *testing.T) {
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.ListenFn(loopback),
		kfake.SeedTopics(2, "terminal-commit", "terminal-quarantine", "terminal-target", "terminal-handoff"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	// A consumer starts to fetch as soon as it knows the position in one partition.
	// The other one can miss that first fetch, and its event then comes a page later.
	// Refuse to open a fetch session for one partition. That returns no events, and
	// the client asks again at once for every partition that is ready by then.
	c.ControlKey(int16(kmsg.Fetch), func(request kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		fetch := request.(*kmsg.FetchRequest)
		partitions := 0
		for _, topic := range fetch.Topics {
			partitions += len(topic.Partitions)
		}
		if fetch.SessionEpoch != 0 || partitions == 2 {
			return nil, nil, false
		}
		response := fetch.ResponseKind().(*kmsg.FetchResponse)
		response.ErrorCode = kerr.InvalidFetchSessionEpoch.Code
		return response, nil, true
	})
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
