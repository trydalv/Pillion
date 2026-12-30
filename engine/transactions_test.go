package main

import (
	"context"
	"net"
	"os"
	"slices"
	"testing"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const txnTopic = "txn-input"
const txnGroup = "txn-ledger"

// Read the group's next offset independently of the subscription. Never
// assume adjacent application records occupy adjacent physical offsets.
func txnCheckpoint(t *testing.T, ctx context.Context, client *kgo.Client, want int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Group = txnGroup
	req.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: txnTopic, Partitions: []int32{0}}}
	for {
		r, err := req.RequestWith(ctx, client)
		check(t, err)
		if r.ErrorCode != 0 || len(r.Topics) != 1 || len(r.Topics[0].Partitions) != 1 {
			t.Fatal("unexpected group offset response")
		}
		p := r.Topics[0].Partitions[0]
		if p.ErrorCode != 0 || p.Offset > want {
			t.Fatalf("group position %d, expected %d (error %d)", p.Offset, want, p.ErrorCode)
		}
		if p.Offset == want {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("group position %d did not reach %d", p.Offset, want)
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func TestTransactionVisibility(t *testing.T) {
	cfg := config(t)
	if addr := os.Getenv("TXN_SIMULATOR"); addr != "" {
		host, _, err := net.SplitHostPort(addr)
		if err != nil || !net.ParseIP(host).IsLoopback() {
			t.Fatal("simulator must be loopback")
		}
		cfg.Broker = addr
	} else if os.Getenv("M3_KAFKA") != "1" {
		t.Skip("requires disposable Kafka or simulator")
	}
	cfg.Subscriptions = map[string]Subscription{"ledger": {Topic: txnTopic, Group: txnGroup, Ordering: "partition", MissingOffset: "earliest"}}
	ctx, cancel := context.WithTimeout(t.Context(), 65*time.Second)
	defer cancel()
	s, err := start(cfg, ctx.Done())
	check(t, err)
	defer s.producer.Close()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	g := s.rpc()
	go g.Serve(l)
	defer g.Stop()

	// Independent nontransactional producer and negative control reader.
	// Direct partition assignment never joins or commits to the tested group.
	plain, err := kgo.NewClient(kgo.SeedBrokers(cfg.Broker), kgo.FetchIsolationLevel(kgo.ReadUncommitted()),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{txnTopic: {0: kgo.NewOffset().AtStart()}}))
	check(t, err)
	defer plain.Close()
	tx, err := kgo.NewClient(kgo.SeedBrokers(cfg.Broker), kgo.TransactionalID("txn-writer"))
	check(t, err)
	defer tx.Close()
	write := func(client *kgo.Client, id string) int64 {
		t.Helper()
		rec := &kgo.Record{Topic: txnTopic, Key: []byte("account"), Value: []byte{0, 0, 0, 0, 41, 14, 144, 3},
			Headers: []kgo.RecordHeader{{Key: "sidecar.source", Value: []byte("urn:local:txn")}, {Key: "sidecar.event-id", Value: []byte(id)}}}
		check(t, client.ProduceSync(ctx, rec).FirstErr())
		return rec.Offset
	}
	control := func(want ...string) {
		t.Helper()
		var ids []string
		for len(ids) < len(want) {
			fetch := plain.PollRecords(ctx, len(want)-len(ids))
			check(t, fetch.Err())
			for _, rec := range fetch.Records() {
				event, err := s.decode(rec)
				check(t, err)
				ids = append(ids, event.Id)
			}
		}
		if !slices.Equal(ids, want) {
			t.Fatalf("uncommitted control saw %v, expected %v", ids, want)
		}
		t.Logf("TXN_CONTROL visible=%v", ids)
	}
	write(plain, "ordinary")
	check(t, tx.BeginTransaction())
	write(tx, "committed")
	check(t, tx.EndTransaction(ctx, kgo.TryCommit))
	check(t, tx.BeginTransaction())
	write(tx, "aborted")
	check(t, tx.EndTransaction(ctx, kgo.TryAbort))
	barrier := write(plain, "barrier")
	control("ordinary", "committed", "aborted", "barrier")

	client := m6Client(t, l.Addr().String())
	sub := subscribe(t, ctx, client, "ledger", 1)
	opened, err := sub.Recv()
	check(t, err)
	if opened.GetOpened() == nil {
		t.Fatal("missing subscription handshake")
	}
	var delivered []string
	acknowledge := func(d *pb.Delivery) {
		t.Helper()
		delivered = append(delivered, d.GetEvent().GetId())
		ack(t, sub, d.Token, pb.Processing_PROCESSING_SUCCESS)
	}
	apply := func(id string) {
		t.Helper()
		acknowledge(m6Receive(t, sub, id))
	}
	apply("ordinary")
	apply("committed")
	apply("barrier")
	position := barrier + 1
	txnCheckpoint(t, ctx, plain, position)

	for _, end := range []kgo.TransactionEndTry{kgo.TryAbort, kgo.TryCommit} {
		pending, later := "open-abort", "after-abort"
		if end == kgo.TryCommit {
			pending, later = "open-commit", "after-commit"
		}
		check(t, tx.BeginTransaction())
		write(tx, pending)
		last := write(plain, later)
		start := time.Now()
		control(pending, later)

		// Keep a receive in progress. A timeout on the stream itself would
		// cancel it and fail to test resumption on the same subscription.
		type result struct {
			frame *pb.SubscribeResponse
			err   error
		}
		next := make(chan result, 1)
		go func() {
			frame, err := sub.Recv()
			next <- result{frame, err}
		}()
		select {
		case early := <-next:
			t.Fatalf("unexpected response with %s unresolved (records=%d, err=%v)", pending, len(early.frame.GetBatch().GetRecords()), early.err)
		case <-time.After(time.Second):
		}
		txnCheckpoint(t, ctx, plain, position)
		// An early response could also arrive during the offset query.
		select {
		case <-next:
			t.Fatalf("subscription responded before resolving %s", pending)
		default:
		}
		release := time.Now()
		check(t, tx.EndTransaction(ctx, end))
		first := <-next
		check(t, first.err)
		records := first.frame.GetBatch().GetRecords()
		expected := later
		if end == kgo.TryCommit {
			expected = pending
		}
		if len(records) != 1 || records[0].GetEvent().GetId() != expected {
			t.Fatalf("expected %s after resolution", expected)
		}
		acknowledge(records[0])
		if end == kgo.TryCommit {
			apply(later)
		}
		wait := time.Since(start)
		txnCheckpoint(t, ctx, plain, last+1)
		t.Logf("TXN_RESOLVED event=%s blocked_at=%d resumed_at=%d held=%s later_wait=%s", pending, position, last+1, release.Sub(start), wait)
		position = last + 1
	}
	drain(t, sub)
	finish(t, sub)
	txnCheckpoint(t, ctx, plain, position)
	want := []string{"ordinary", "committed", "barrier", "after-abort", "open-commit", "after-commit"}
	if !slices.Equal(delivered, want) {
		t.Fatalf("delivered %v, expected %v", delivered, want)
	}
	t.Logf("TXN_OK delivered=%d aborted=0 premature=0 position=%d ids=%v", len(delivered), position, delivered)

	// A marker or aborted transaction can leave a harmless gap in the
	// fetched offsets. A visible record with an unknown writer cannot.
	t.Run("unsupported writer blocks both attempts", func(t *testing.T) {
		unknown := &kgo.Record{Topic: txnTopic, Key: []byte("account"), Value: []byte{0, 0, 0, 0, 99, 14, 144, 3},
			Headers: []kgo.RecordHeader{{Key: "sidecar.source", Value: []byte("urn:local:txn")}, {Key: "sidecar.event-id", Value: []byte("unknown")}}}
		check(t, plain.ProduceSync(ctx, unknown).FirstErr())
		later := write(plain, "after-unknown")
		for range 2 {
			replacement := subscribe(t, ctx, client, "ledger", 1)
			hello, err := replacement.Recv()
			check(t, err)
			if hello.GetOpened() == nil {
				t.Fatal("replacement did not open")
			}
			if _, err := replacement.Recv(); status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("expected unknown writer to block delivery, got %v", err)
			}
			txnCheckpoint(t, ctx, plain, position)
		}
		t.Logf("INPUT_BLOCK_OK unknown=%d later=%d position=%d opens=2", unknown.Offset, later, position)
	})
}
