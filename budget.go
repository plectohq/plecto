package plecto

import (
	"context"
	"sync"
)

// budget bounds the bytes of outbound message copies a Conn holds. Each channel has a reserve
// that only it may use first, and every channel may also draw from one shared pool, so a
// channel with blocked senders can never take the bytes another channel needs for one
// message. The reserves and the pool add up to the connection's total.
//
// Callers that cannot be served at once wait, but at most maxSendWaiters per channel, so the
// bookkeeping for waiting callers is finite: a Conn has at most 32 channels (their inbound
// windows share 32 message slots), which makes 32 times maxSendWaiters waiters in all.
type budget struct {
	mu      sync.Mutex
	pool    uint64   // bytes left in the shared pool
	used    []uint64 // bytes held per channel
	reserve []uint64 // bytes per channel that never come from the pool
	nwait   []int    // waiters per channel
	waiters []*waiter
}

// maxSendWaiters is how many callers may wait for budget on one channel.
const maxSendWaiters = 64

type waiter struct {
	ch      int
	n       uint64
	ready   chan struct{}
	granted bool
}

func newBudget(total uint64, reserve []uint64) *budget {
	pool := total
	for _, r := range reserve {
		pool -= r
	}
	return &budget{pool: pool, used: make([]uint64, len(reserve)), reserve: reserve, nwait: make([]int, len(reserve))}
}

// over is the part of a channel's holding that is drawn from the pool.
func (b *budget) over(ch int, held uint64) uint64 {
	if held <= b.reserve[ch] {
		return 0
	}
	return held - b.reserve[ch]
}

// tryTake takes n bytes for ch if the pool covers what goes beyond its reserve. b.mu is held.
func (b *budget) tryTake(ch int, n uint64) bool {
	need := b.over(ch, b.used[ch]+n) - b.over(ch, b.used[ch])
	if need > b.pool {
		return false
	}
	b.pool -= need
	b.used[ch] += n
	return true
}

// tryAcquire takes n bytes for ch only if that needs no waiting and no earlier caller waits.
func (b *budget) tryAcquire(ch int, n uint64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.nwait[ch] == 0 && b.tryTake(ch, n)
}

// acquire waits until n bytes are available for ch, ctx ends, or done closes. Waiters of one
// channel are served in order; a waiter that does not fit does not hold up other channels.
// When maxSendWaiters callers already wait on ch it returns ErrOverloaded without allocating.
func (b *budget) acquire(ctx context.Context, done <-chan struct{}, ch int, n uint64) error {
	b.mu.Lock()
	if b.nwait[ch] == 0 && b.tryTake(ch, n) {
		b.mu.Unlock()
		return nil
	}
	if b.nwait[ch] >= maxSendWaiters {
		b.mu.Unlock()
		return ErrOverloaded
	}
	w := &waiter{ch: ch, n: n, ready: make(chan struct{})}
	b.waiters = append(b.waiters, w)
	b.nwait[ch]++
	b.mu.Unlock()

	var err error
	select {
	case <-w.ready:
		return nil
	case <-ctx.Done():
		err = ctx.Err()
	case <-done:
		err = ErrClosed
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if w.granted { // granted while we were giving up
		b.giveBack(ch, n)
		return err
	}
	for i, x := range b.waiters {
		if x == w {
			b.waiters = append(b.waiters[:i:i], b.waiters[i+1:]...)
			b.nwait[ch]--
			break
		}
	}
	b.grant() // our departure may unblock a later waiter of the same channel
	return err
}

// release returns n bytes held by ch and wakes the waiters that now fit.
func (b *budget) release(ch int, n uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.giveBack(ch, n)
}

func (b *budget) giveBack(ch int, n uint64) {
	b.pool += b.over(ch, b.used[ch]) - b.over(ch, b.used[ch]-n)
	b.used[ch] -= n
	b.grant()
}

// grant serves waiters in arrival order, skipping the later waiters of a channel whose
// earlier waiter did not fit. b.mu is held.
func (b *budget) grant() {
	blocked := make(map[int]struct{})
	kept := b.waiters[:0]
	for _, w := range b.waiters {
		if _, stuck := blocked[w.ch]; !stuck && b.tryTake(w.ch, w.n) {
			w.granted = true
			b.nwait[w.ch]--
			close(w.ready)
			continue
		}
		blocked[w.ch] = struct{}{}
		kept = append(kept, w)
	}
	clear(b.waiters[len(kept):])
	b.waiters = kept
}
