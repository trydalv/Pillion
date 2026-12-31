package delivery

import "time"

// Active returns only live attempts. Never perform a side effect for a stale token.
func (p *Page) Active(token string) (int, int, bool) {
	i, ok := p.active[token]
	if !ok {
		return 0, 0, false
	}
	return i, p.entries[i].tries, true
}

// Draining reports whether attempts can be given back without being handled.
// Otherwise the record would be dispatched again at once.
func (p *Page) Draining() bool { return p.window.Draining() }

// Block releases the attempt, but leaves the record unresolved. Nothing starts
// behind it in its partition any more. Finish the rest of this poll before
// closing the stream and discarding the tail.
func (p *Page) Block(token string) {
	i, _, ok := p.Active(token)
	if !ok {
		return
	}
	e := &p.entries[i]
	delete(p.active, token)
	p.window.Release(token)
	e.token = ""
	if p.blocked == nil {
		p.blocked = map[int32]int{}
	}
	if first, ok := p.blocked[e.Partition]; !ok || i < first {
		p.blocked[e.Partition] = i
	}
}

// Records at or behind a failed one cannot be committed. Handling them now would
// only repeat them later, even if their own key is healthy.
func (p *Page) behind(i int) bool {
	first, ok := p.blocked[p.entries[i].Partition]
	return ok && i >= first
}
func (p *Page) Stalled() bool {
	if len(p.blocked) == 0 || len(p.active) > 0 {
		return false
	}
	for i, e := range p.entries {
		if !e.done && !p.behind(i) {
			return false
		}
	}
	return true
}

// Breaker is owned by the single active stream for a logical subscription.
// Keep at most five distinct failed source positions, even across reconnects.
type Position struct {
	Partition int32
	Offset    int64
}
type Breaker struct {
	recent map[Position]time.Time
	until  time.Time
}

func (b *Breaker) Open(now time.Time) bool { return now.Before(b.until) }
func (b *Breaker) Fail(pos Position, now time.Time) bool {
	if b.Open(now) {
		return true
	}
	if b.recent == nil {
		b.recent = map[Position]time.Time{}
	}
	for k, t := range b.recent {
		if now.Sub(t) >= 10*time.Second {
			delete(b.recent, k)
		}
	}
	b.recent[pos] = now
	if len(b.recent) < 5 {
		return false
	}
	b.until = now.Add(30 * time.Second)
	clear(b.recent)
	return true
}
