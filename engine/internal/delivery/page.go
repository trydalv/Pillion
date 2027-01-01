// Package delivery owns a single bounded poll in fetched order. One goroutine
// drives a page. Indices refer to the original records, never synthetic offsets.
package delivery

import (
	"errors"
	"github.com/trydalv/kafka-tcp-sidecar/contract/session"
	"math/rand/v2"
	"time"
)

const MaxPoll = 500

// MaxAttempts is how often a handler gets an event before it blocks.
const MaxAttempts = 3

var ErrBlocked = errors.New("unresolved record requires intervention")

type Item struct {
	Partition int32
	Offset    int64
	Size      uint64
}
type entry struct {
	Item
	lane  int // an ordered page has at most one unfinished record per lane
	done  bool
	token string
	sent  int // the order in which the application got them
	tries int
	ready time.Time
}

// A lane is a partition, or a key within one. An empty key is not a missing key.
type lane struct {
	partition int32
	key       string
	missing   bool
}
type Page struct {
	blocked   map[int32]int // index of the first failed record in a partition
	entries   []entry
	seen      []int // the last round that reached each lane
	round     int
	active    map[string]int
	sent      int
	window    *session.Window
	ordered   bool
	remaining int
	committed map[int32]int64
}

// New accepts any total size. The records are already in memory, and refusing
// them would replay the same poll forever. MaxPoll and MaxEvent bound a page.
// The window separately bounds bytes in flight to the application.
func New(items []Item, w *session.Window, ordered bool) (*Page, error) {
	return newPage(items, nil, w, ordered)
}

// NewKeyed keeps order per key within each partition. Records without a key have
// no identity that could prove them independent, so they stay in order together.
func NewKeyed(items []Item, keys [][]byte, w *session.Window) (*Page, error) {
	if len(keys) != len(items) {
		return nil, session.ErrLimit
	}
	return newPage(items, keys, w, true)
}

func newPage(items []Item, keys [][]byte, w *session.Window, ordered bool) (*Page, error) {
	if len(items) == 0 || len(items) > MaxPoll {
		return nil, session.ErrLimit
	}
	p := &Page{window: w, ordered: ordered, remaining: len(items), active: map[string]int{}, committed: map[int32]int64{}}
	last := map[int32]int64{}
	lanes := map[lane]int{}
	for i, it := range items {
		if prev, ok := last[it.Partition]; ok && it.Offset <= prev {
			return nil, ErrBlocked
		}
		if it.Offset < 0 || it.Size == 0 || it.Size > session.MaxEvent {
			return nil, session.ErrLimit
		}
		last[it.Partition] = it.Offset
		l := lane{partition: it.Partition}
		if keys != nil {
			l.key, l.missing = string(keys[i]), keys[i] == nil
		}
		n, ok := lanes[l]
		if !ok {
			n = len(lanes)
			lanes[l] = n
		}
		p.entries = append(p.entries, entry{Item: it, lane: n})
	}
	p.seen = make([]int, len(lanes))
	return p, nil
}

type Dispatch struct {
	Index   int
	Token   string
	Attempt int
}

func (p *Page) Next(now time.Time, limit int) ([]Dispatch, error) {
	var out []Dispatch
	var bytes uint64
	p.round++
	for i := range p.entries {
		e := &p.entries[i]
		if e.done || p.behind(i) || (p.ordered && p.seen[e.lane] == p.round) {
			continue
		}
		p.seen[e.lane] = p.round
		if e.token != "" || now.Before(e.ready) {
			continue
		}
		// Reserve enough envelope space for each token and length delimiter.
		if len(out) >= limit || bytes+e.Size+64 > session.MaxFrame {
			break
		}
		token, err := p.window.Issue(e.Size)
		if err == session.ErrPaused {
			break
		}
		if err != nil {
			return nil, err
		}
		bytes += e.Size + 64
		e.tries++
		p.sent++
		e.token, e.sent = token, p.sent
		p.active[token] = i
		out = append(out, Dispatch{i, token, e.tries})
	}
	return out, nil
}

type Outcome int

const (
	Success Outcome = iota + 1
	Retry
	Reject
	Unstarted // never reached a handler, so it does not count as a try
)

func (p *Page) Resolve(token string, result Outcome, now time.Time) error {
	i, ok := p.active[token]
	if !ok {
		return nil
	}
	if result != Success && result != Retry && result != Unstarted {
		return ErrBlocked
	}
	e := &p.entries[i]
	if result == Retry && e.tries >= MaxAttempts {
		return ErrBlocked
	}
	delete(p.active, token)
	p.window.Release(token)
	e.token = ""
	switch result {
	case Success:
		e.done = true
		p.remaining--
	case Unstarted:
		e.tries--
	default:
		delay := 50 * time.Millisecond << (e.tries - 1)
		e.ready = now.Add(delay + rand.N(delay))
	}
	return nil
}

// Tried carries over attempts that an earlier page could not finish.
func (p *Page) Tried(index, tries int) { p.entries[index].tries = tries }

// Oldest is the unfinished event that the application has had for the longest. It
// starts events in the order in which it gets them, so this one has surely started.
func (p *Page) Oldest() (oldest Dispatch, ok bool) {
	first := 0
	for token, i := range p.active {
		if e := p.entries[i]; first == 0 || e.sent < first {
			first, oldest = e.sent, Dispatch{i, token, e.tries}
		}
	}
	return oldest, first > 0
}

func (p *Page) Done() bool   { return p.remaining == 0 }
func (p *Page) Pending() int { return len(p.active) }

// Commit only the last actual record in each resolved partition prefix.
// A failed commit terminates the session. Never advance local state on error.
func (p *Page) Commit(write func([]int) error) error {
	blocked := map[int32]bool{}
	latest := map[int32]int{}
	for i, e := range p.entries {
		if !e.done {
			blocked[e.Partition] = true
		}
		if !blocked[e.Partition] {
			latest[e.Partition] = i
		}
	}
	var indices []int
	for part, i := range latest {
		if p.entries[i].Offset+1 > p.committed[part] {
			indices = append(indices, i)
		}
	}
	if len(indices) == 0 {
		return nil
	}
	if err := write(indices); err != nil {
		return err
	}
	for _, i := range indices {
		e := p.entries[i]
		p.committed[e.Partition] = e.Offset + 1
	}
	return nil
}
