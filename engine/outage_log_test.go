package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
)

func TestOutageLog(t *testing.T) {
	var out bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&out)
	defer log.SetOutput(previous)
	start := time.Unix(1000, 0)
	var state recoveryState
	state.resumed("orders", start)
	state.lost("orders", "commit", context.DeadlineExceeded, start)
	state.lost("orders", "fetch", errors.New("dial tcp broker.internal:9092: refused"), start.Add(5*time.Second))
	state.lost("orders", "commit", fmt.Errorf("wrapped: %w", kerr.NotCoordinator), start.Add(8*time.Second))
	state.resumed("orders", start.Add(20*time.Second))
	state.resumed("orders", start.Add(30*time.Second))
	for _, want := range []string{
		`event=consumer_lost subscription="orders" operation=commit reason=TIMEOUT`,
		`event=consumer_lost subscription="orders" operation=fetch reason=CONNECTION`,
		`event=consumer_lost subscription="orders" operation=commit reason=NOT_COORDINATOR`,
		`event=consumer_resumed subscription="orders" paused_ms=20000`,
	} {
		if strings.Count(out.String(), want) != 1 {
			t.Errorf("want one %q in:\n%s", want, out.String())
		}
	}
	if n := strings.Count(out.String(), "\n"); n != 4 || strings.Contains(out.String(), "broker.internal") {
		t.Fatalf("unexpected log:\n%s", out.String())
	}
}
