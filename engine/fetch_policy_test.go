//go:build pollbench

package main

import (
	"fmt"
	"os"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Compare fetch policies on the disposable three-broker cluster started by
// fetch-policy.ps1. Never point this at another cluster. It creates topics.
func TestFetchPolicy(t *testing.T) {
	if os.Getenv("FETCH_POLICY") != "1" {
		t.Skip("run engine/fetch-policy.ps1")
	}
	runs, err := strconv.Atoi(os.Getenv("FETCH_POLICY_RUNS"))
	check(t, err)
	cfg := config(t)
	cfg.Broker = "broker2:29092"
	keys := profileKeys()

	// Create the group coordinator's topic and warm the connections.
	createPinned(t, cfg, "warmup")
	measureCatchUp(t, cfg, catchPlan{topic: "warmup", backlog: 640, live: 5120,
		kib: 2048, slots: 0, keys: keys["balanced"], limit: 60 * time.Second})

	// Two slots over three brokers stand in for a cluster with more idle
	// leaders than slots. Zero means one slot per broker.
	policies := []struct{ kib, slots, wait int }{
		{2048, 1, 5000}, // release setting
		{2048, 2, 5000},
		{2048, 3, 5000},
		{2048, 0, 5000},
		{2048, 1, 250},
		{8, 0, 5000},
		{8, 1, 250},
	}
	for run := 1; run <= runs; run++ {
		for _, profile := range []string{"balanced", "idle", "hot", "memory"} {
			for _, p := range policies {
				topic := fmt.Sprintf("%s-%d-%d-%d-r%d", profile, p.kib, p.slots, p.wait, run)
				t.Run(topic, func(t *testing.T) {
					createPinned(t, cfg, topic)
					plan := catchPlan{topic: topic, backlog: 16384, live: 40960, kib: p.kib, slots: p.slots,
						waitMS: p.wait, keys: keys[profile], limit: 30 * time.Second, partial: true}
					if profile == "memory" {
						// About 48 MiB, enough to fill one 4 MiB response per broker.
						plan.backlog, plan.live, plan.pad, plan.keys = 49152, 10240, 1024, keys["balanced"]
					}
					measureCatchUp(t, cfg, plan)
				})
			}
		}
		slices.Reverse(policies)
	}
	if !t.Failed() {
		t.Log("FETCH_POLICY_OK")
	}
}

func createPinned(t *testing.T, cfg Config, topic string) {
	t.Helper()
	c, err := kgo.NewClient(kgo.SeedBrokers(cfg.Broker))
	check(t, err)
	defer c.Close()
	req := kmsg.NewPtrCreateTopicsRequest()
	req.TimeoutMillis = 15000
	spec := kmsg.NewCreateTopicsRequestTopic()
	spec.Topic, spec.NumPartitions, spec.ReplicationFactor = topic, -1, -1
	for p := range int32(12) {
		a := kmsg.NewCreateTopicsRequestTopicReplicaAssignment()
		a.Partition = p
		a.Replicas = []int32{p%3 + 1, (p+1)%3 + 1, (p+2)%3 + 1}
		spec.ReplicaAssignment = append(spec.ReplicaAssignment, a)
	}
	req.Topics = append(req.Topics, spec)
	res, err := req.RequestWith(t.Context(), c)
	check(t, err)
	if len(res.Topics) != 1 || res.Topics[0].ErrorCode != 0 {
		t.Fatalf("creating %s: %+v", topic, res.Topics)
	}
	// Let the metadata reach every broker before checking leadership.
	time.Sleep(time.Second)
	checkLeaders(t, cfg, topic)
}

func statusKiB(field string) int64 {
	b, _ := os.ReadFile("/proc/self/status")
	for _, line := range strings.Split(string(b), "\n") {
		if rest, ok := strings.CutPrefix(line, field); ok {
			n, _ := strconv.ParseInt(strings.Fields(rest)[0], 10, 64)
			return n
		}
	}
	return -1
}

// Return the resident size after releasing free heap, and restart the kernel's
// high-water mark. Values cover this whole test process, which also holds the
// producer, the peer and its ledger. Compare policies, not absolute sizes.
func resetPeakRSS() int64 {
	debug.FreeOSMemory()
	if os.WriteFile("/proc/self/clear_refs", []byte("5"), 0) != nil {
		return -1
	}
	return statusKiB("VmRSS:")
}
