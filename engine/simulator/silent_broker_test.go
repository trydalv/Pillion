package main

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// The leader keeps its connections open but answers nothing any more, like a frozen
// machine. Another broker takes over six seconds later.
func TestSilentLeader(t *testing.T) {
	c, err := kfake.NewCluster(kfake.NumBrokers(3), kfake.SeedTopics(1, "silent"), kfake.ListenFn(loopback))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.MoveTopicPartition("silent", 0, 0); err != nil {
		t.Fatal(err)
	}
	var produced atomic.Int64
	var silent atomic.Bool
	c.Control(func(request kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if c.CurrentNode() != 0 {
			return nil, nil, false
		}
		// Every publisher has a working connection by then.
		if request.Key() == int16(kmsg.Produce) && produced.Add(1) == 200 {
			silent.Store(true)
			time.AfterFunc(6*time.Second, func() {
				if err := c.MoveTopicPartition("silent", 0, 1); err != nil {
					t.Error(err)
				}
			})
		}
		return nil, nil, silent.Load()
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "test", "-race", "-count=1", "-v", "-run", "^TestSilentBroker$", ".")
	cmd.Dir = ".."
	cmd.Env = append(os.Environ(), "SILENT_SIMULATOR="+strings.Join(c.ListenAddrs(), ","))
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
}
