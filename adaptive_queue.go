package valkey

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/cpu"
)

const (
	// adaptiveChunkShift sets each chunk to 32 slots (1 << 5).
	// A single chunk holds 32 lightweight slots (~4.8 KiB, ~33 heap objects vs
	// ~336 KiB and ~3,585 heap objects for a pre-allocated ring(10)).
	// 32 slots keeps 2 lock-free fast spares covering 64-command bursts without
	// hitting chunkMu while halving boundary-detach frequency vs 16-slot chunks.
	adaptiveChunkShift = 5
	adaptiveChunkSize  = 1 << adaptiveChunkShift
	adaptiveChunkMask  = adaptiveChunkSize - 1

	// defaultAdaptiveShrinkIdle is how long burst-allocated spare chunks beyond
	// the active working set may remain parked before FinishResult drops them
	// so Go GC can reclaim them.
	defaultAdaptiveShrinkIdle = 30 * time.Second
)

// adaptiveQueue is a bounded, lock-free-hot-path, workload-adaptive command
// pipeline queue implementing the valkey-go queue interface.
//
// Design:
//   - Capacity is bounded at maxCap = 2^factor (matching ring(factor)), enforced
//     via an atomic inflight permit counter before claiming a sequence number.
//     Permits are released only after FinishResult resets slot mark=0, so
//     write - read2 <= maxCap always holds and live commands never collide.
//   - Slots are grouped into 32-slot chunks in []atomic.Pointer[adaptiveChunk].
//     Connections start with 1 chunk (32 slots) and lazily allocate additional
//     chunks only when concurrent in-flight depth exceeds allocated chunks.
//   - Whenever FinishResult exits a chunk boundary (oldRead2&mask == mask) and
//     load is at or below half capacity (and <= maxCap - chunkSize - 1),
//     FinishResult reserves chunkSize+1 total phantom permits (our finished
//     command + chunkSize extra) so neither producers nor the writer (read1)
//     can sit in or wrap into the exited chunk ci, detaches chunks[ci], and
//     recycles it into fastSpare (lock-free) or spares. Active chunks therefore
//     track ceil(actual_inflight / chunkSize) + 1 in real time without causing
//     false backpressure or ABA races against WaitForWrite/NextWriteCmd.
//   - Once traffic stays below 1 chunk (<= chunkSize in-flight) for shrinkIdle,
//     excess parked spares are dropped directly under chunkMu (no idle-to-zero
//     required); when traffic drains to zero for shrinkIdle, any extra active
//     chunks are also reclaimed.
//   - When the queue reaches maxCap, PutOne / PutMulti honor ctx.Done() instead
//     of blocking past the caller's deadline.
type adaptiveQueue struct {
	maxCap    int
	mask      uint64
	numChunks int
	chunks    []atomic.Pointer[adaptiveChunk]

	_        cpu.CacheLinePad
	inflight atomic.Int64

	_     cpu.CacheLinePad
	write atomic.Uint64

	_           cpu.CacheLinePad
	read1       uint64
	writerSlept atomic.Uint32
	writeWake   chan struct{}

	_               cpu.CacheLinePad
	read2           uint64
	pendingSlot     *adaptiveSlot
	pendingReleases atomic.Int64 // un-flushed completed permits (written only by FinishResult; <= adaptiveChunkSize-1)
	idleSinceNs     int64        // owned exclusively by single-threaded FinishResult

	// Lock-free 2-slot spare cache for zero-alloc chunk sliding, plus a bounded
	// spare stack guarded by chunkMu when concurrency spans more than 2 chunks
	// or when racing to install a new chunk on growth.
	// Note: fastSpare + fastSpare2 cover up to 64 slots completely lock-free;
	// spares covers deeper pipelines and drops on idle shrink.
	_          cpu.CacheLinePad
	fastSpare  atomic.Pointer[adaptiveChunk]
	fastSpare2 atomic.Pointer[adaptiveChunk]
	chunkMu    sync.Mutex
	spares     []*adaptiveChunk
	shrinkIdle time.Duration
	nowFn      func() int64

	// Slow-path synchronization when the queue is completely full (inflight == maxCap).
	// Intrusive FIFO waiter list avoids slice growth/reallocation and allows
	// O(1) unlink on context cancellation so fullWaiter structs can be safely
	// recycled through fullWaiterPool with zero allocations per wait.
	_                cpu.CacheLinePad
	fullWaitersCount atomic.Int32
	fullMu           sync.Mutex
	waitHead         *fullWaiter
	waitTail         *fullWaiter

	// Telemetry (atomic counters updated only on slow paths or peak transitions).
	// activePhantoms records permits transiently reserved by FinishResult during
	// detach/shrink so peakInFlight reports real command concurrency rather than
	// phantom-inflated values. Put peakInFlight on its own cache line so producer
	// reads never share a line with FinishResult's activeChunks/activePhantoms writes.
	_                cpu.CacheLinePad
	peakInFlight     atomic.Int64
	_                cpu.CacheLinePad
	activePhantoms   atomic.Int64
	activeChunks     atomic.Int64
	spareChunks      atomic.Int64
	totalGrows       atomic.Int64
	totalShrinks     atomic.Int64
	totalFullWaits   atomic.Int64
	totalFullCancels atomic.Int64
}

type adaptiveChunk struct {
	slots [adaptiveChunkSize]adaptiveSlot
}

type adaptiveSlot struct {
	ch    chan ValkeyResult // unbuffered, required by pipe.go abort/drain semantics
	one   Completed
	multi []Completed
	resps []ValkeyResult
	mark  atomic.Uint32 // 0 = empty, 1 = ready for write, 2 = written / awaiting result
}

type fullWaiter struct {
	ch     chan struct{}
	prev   *fullWaiter
	next   *fullWaiter
	inList bool
}

var fullWaiterPool = sync.Pool{
	New: func() any {
		return &fullWaiter{ch: make(chan struct{}, 1)}
	},
}

var _ queue = (*adaptiveQueue)(nil)

func newAdaptiveQueue(factor int) *adaptiveQueue {
	return newAdaptiveQueueWithOptions(factor, defaultAdaptiveShrinkIdle, nil)
}

func newAdaptiveQueueWithOptions(factor int, shrinkIdle time.Duration, nowFn func() int64) *adaptiveQueue {
	if factor <= 0 {
		factor = DefaultRingScale
	}
	maxCap := 2 << (factor - 1)
	numChunks := max((maxCap+adaptiveChunkSize-1)/adaptiveChunkSize, 1)
	if shrinkIdle <= 0 {
		shrinkIdle = defaultAdaptiveShrinkIdle
	}
	if nowFn == nil {
		nowFn = func() int64 { return time.Now().UnixNano() }
	}
	q := &adaptiveQueue{
		maxCap:     maxCap,
		mask:       uint64(maxCap - 1),
		numChunks:  numChunks,
		chunks:     make([]atomic.Pointer[adaptiveChunk], numChunks),
		writeWake:  make(chan struct{}, 1),
		shrinkIdle: shrinkIdle,
		nowFn:      nowFn,
	}
	// Pre-allocate chunk 0 so the first command has zero hot-path allocations.
	q.chunks[0].Store(newAdaptiveChunk())
	q.activeChunks.Store(1)
	return q
}

func newAdaptiveChunk() *adaptiveChunk {
	c := &adaptiveChunk{}
	for i := range c.slots {
		c.slots[i].ch = make(chan ValkeyResult)
	}
	return c
}

func (q *adaptiveQueue) recycleChunk(c *adaptiveChunk) {
	if q.fastSpare.CompareAndSwap(nil, c) {
		return
	}
	if q.fastSpare2.CompareAndSwap(nil, c) {
		return
	}
	q.chunkMu.Lock()
	q.spares = append(q.spares, c)
	q.spareChunks.Add(1)
	q.chunkMu.Unlock()
}

func (q *adaptiveQueue) popFastSpare() *adaptiveChunk {
	if c := q.fastSpare.Swap(nil); c != nil {
		return c
	}
	return q.fastSpare2.Swap(nil)
}

func (q *adaptiveQueue) ensureChunk(ci uint64) *adaptiveChunk {
	if c := q.chunks[ci].Load(); c != nil {
		return c
	}
	// Lock-free fast path: pop a recycled chunk from the 2-slot fastSpare cache.
	if recycled := q.popFastSpare(); recycled != nil {
		if q.chunks[ci].CompareAndSwap(nil, recycled) {
			q.activeChunks.Add(1)
			return recycled
		}
		// Another producer won the race to install chunks[ci]; return recycled
		// chunk so it is not lost.
		q.recycleChunk(recycled)
		if existing := q.chunks[ci].Load(); existing != nil {
			return existing
		}
	}

	// Re-check before acquiring chunkMu in case another producer just installed
	// chunks[ci] via the lock-free fastSpare path.
	if c := q.chunks[ci].Load(); c != nil {
		return c
	}

	q.chunkMu.Lock()
	c := q.chunks[ci].Load()
	if c == nil {
		if recycled := q.popFastSpare(); recycled != nil {
			c = recycled
		} else if n := len(q.spares); n > 0 {
			c = q.spares[n-1]
			q.spares[n-1] = nil
			q.spares = q.spares[:n-1]
			q.spareChunks.Add(-1)
		} else {
			c = newAdaptiveChunk()
			q.totalGrows.Add(1)
		}
		// Must use CompareAndSwap because the lock-free fastSpare path above
		// can install chunks[ci] concurrently without holding chunkMu.
		if q.chunks[ci].CompareAndSwap(nil, c) {
			q.activeChunks.Add(1)
		} else {
			// Winner installed chunks[ci]; return c to spares while holding chunkMu.
			if !q.fastSpare.CompareAndSwap(nil, c) && !q.fastSpare2.CompareAndSwap(nil, c) {
				q.spares = append(q.spares, c)
				q.spareChunks.Add(1)
			}
			c = q.chunks[ci].Load()
		}
	}
	q.chunkMu.Unlock()
	return c
}

func (q *adaptiveQueue) recordPeak(n int64) {
	// Fast path: skip reading activePhantoms/pendingReleases unless n exceeds
	// peakInFlight. Keeps the producer hot path off FinishResult's cache lines.
	cur := q.peakInFlight.Load()
	if n <= cur {
		return
	}
	if p := q.activePhantoms.Load(); p > 0 {
		n -= p
	}
	if d := q.pendingReleases.Load(); d > 0 {
		n -= d
	}
	if n > cur {
		q.peakInFlight.CompareAndSwap(cur, n)
	}
}

func (q *adaptiveQueue) acquirePermit(ctx context.Context) error {
	// Skip contending on inflight when callers are already queued: preserves
	// FIFO fairness and eliminates cross-core cache-line ping-pong on inflight
	// during heavy over-saturation.
	if q.fullWaitersCount.Load() == 0 {
		n := q.inflight.Add(1)
		if n <= int64(q.maxCap) {
			q.recordPeak(n)
			return nil
		}
		q.inflight.Add(-1)
	}
	return q.waitForPermit(ctx)
}

func (q *adaptiveQueue) pushWaiterLocked(w *fullWaiter) {
	w.prev = q.waitTail
	w.next = nil
	w.inList = true
	if q.waitTail != nil {
		q.waitTail.next = w
	} else {
		q.waitHead = w
	}
	q.waitTail = w
}

func (q *adaptiveQueue) popWaiterLocked() *fullWaiter {
	w := q.waitHead
	if w == nil {
		return nil
	}
	q.waitHead = w.next
	if q.waitHead != nil {
		q.waitHead.prev = nil
	} else {
		q.waitTail = nil
	}
	w.prev = nil
	w.next = nil
	w.inList = false
	q.fullWaitersCount.Add(-1)
	return w
}

func (q *adaptiveQueue) unlinkWaiterLocked(w *fullWaiter) {
	if w.prev != nil {
		w.prev.next = w.next
	} else {
		q.waitHead = w.next
	}
	if w.next != nil {
		w.next.prev = w.prev
	} else {
		q.waitTail = w.prev
	}
	w.prev = nil
	w.next = nil
	w.inList = false
	q.fullWaitersCount.Add(-1)
}

// tryClaimPendingRelease atomically claims 1 deferred permit from
// pendingReleases if FinishResult deferred permits before blocking on a slow
// reply. Only called on the slow path inside waitForPermit under fullMu.
// Returns true if a deferred permit was claimed (inflight stays unchanged
// because the caller directly inherits the already-counted permit).
func (q *adaptiveQueue) tryClaimPendingRelease() bool {
	for {
		p := q.pendingReleases.Load()
		if p <= 0 {
			return false
		}
		if q.pendingReleases.CompareAndSwap(p, p-1) {
			return true
		}
	}
}

func (q *adaptiveQueue) waitForPermit(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		q.totalFullCancels.Add(1)
		return err
	}

	w := fullWaiterPool.Get().(*fullWaiter)

	q.fullMu.Lock()
	// Increment fullWaitersCount BEFORE checking inflight under fullMu
	// (Dekker ordering against FinishResult's inflight.Add(-...) followed by
	// fullWaitersCount.Load()).
	q.fullWaitersCount.Add(1)
	gotPermit := false
	if n := q.inflight.Add(1); n <= int64(q.maxCap) {
		q.recordPeak(n)
		gotPermit = true
	} else {
		q.inflight.Add(-1)
		// Reclaim a deferred permit if FinishResult batched releases and then
		// blocked waiting for a slow reply on the next command.
		if q.tryClaimPendingRelease() {
			gotPermit = true
		}
	}
	if gotPermit {
		if q.waitHead == nil {
			q.fullWaitersCount.Add(-1)
			q.fullMu.Unlock()
			fullWaiterPool.Put(w)
			return nil
		}
		// Maintain FIFO: hand the freshly discovered permit to waitHead and
		// place ourselves at the tail.
		head := q.popWaiterLocked()
		q.pushWaiterLocked(w)
		head.ch <- struct{}{}
		q.fullMu.Unlock()
	} else {
		q.totalFullWaits.Add(1)
		q.pushWaiterLocked(w)
		q.fullMu.Unlock()
	}

	ctxCh := ctx.Done()
	if ctxCh == nil {
		// Direct permit handoff: waking from w.ch transfers ownership of 1
		// live permit directly without re-contending on inflight or fullMu.
		<-w.ch
		fullWaiterPool.Put(w)
		return nil
	}

	select {
	case <-w.ch:
		fullWaiterPool.Put(w)
		return nil
	case <-ctxCh:
		q.fullMu.Lock()
		if w.inList {
			q.unlinkWaiterLocked(w)
		} else {
			// FinishResult (or another cancelling waiter) already popped w and
			// sent its permit into w.ch under fullMu. Drain it and pass the
			// permit to the next waiter, or release it if none remain.
			<-w.ch
			if next := q.popWaiterLocked(); next != nil {
				next.ch <- struct{}{}
			} else {
				q.inflight.Add(-1)
			}
		}
		q.fullMu.Unlock()
		fullWaiterPool.Put(w)
		q.totalFullCancels.Add(1)
		return ctx.Err()
	}
}

// releasePermits releases count inflight permits (count >= 1). When waiters are
// queued it hands permits directly to head waiters under fullMu (keeping
// inflight at maxCap so no fast-path caller can steal them) and subtracts any
// remainder from inflight. Otherwise it takes the lock-free inflight.Add(-count)
// fast path and re-checks fullWaitersCount for Dekker safety.
// Returns the post-decrement inflight count (or q.maxCap if waiters remained
// after handing off all permits).
func (q *adaptiveQueue) releasePermits(count int64) int64 {
	if q.fullWaitersCount.Load() > 0 {
		q.fullMu.Lock()
		for count > 0 && q.waitHead != nil {
			w := q.popWaiterLocked()
			w.ch <- struct{}{}
			count--
		}
		var rem int64
		if count > 0 {
			rem = q.inflight.Add(-count)
		} else {
			// Also wake any remaining waiters if extra permits became available
			// (e.g. from phantom-permit release or cancellations).
			for q.waitHead != nil {
				if n := q.inflight.Add(1); n <= int64(q.maxCap) {
					q.recordPeak(n)
					next := q.popWaiterLocked()
					next.ch <- struct{}{}
				} else {
					q.inflight.Add(-1)
					break
				}
			}
			rem = int64(q.maxCap)
		}
		q.fullMu.Unlock()
		return rem
	}
	rem := q.inflight.Add(-count)
	if q.fullWaitersCount.Load() > 0 {
		q.drainWaitersFromAvailablePermits()
	}
	return rem
}

// drainWaitersFromAvailablePermits grants free permits (up to maxCap) directly
// to queued waiters. Used after phantom-permit release or when a waiter raced
// with the lock-free releasePermit fast path.
func (q *adaptiveQueue) drainWaitersFromAvailablePermits() {
	q.fullMu.Lock()
	for q.waitHead != nil {
		if n := q.inflight.Add(1); n <= int64(q.maxCap) {
			q.recordPeak(n)
			w := q.popWaiterLocked()
			w.ch <- struct{}{}
		} else {
			q.inflight.Add(-1)
			break
		}
	}
	q.fullMu.Unlock()
}

func (q *adaptiveQueue) wakeWriterIfSlept() {
	if q.writerSlept.Load() != 0 && q.writerSlept.Swap(0) != 0 {
		select {
		case q.writeWake <- struct{}{}:
		default:
		}
	}
}

func (q *adaptiveQueue) PutOne(ctx context.Context, m Completed) (chan ValkeyResult, error) {
	if err := q.acquirePermit(ctx); err != nil {
		return nil, err
	}
	seq := q.write.Add(1) - 1
	idx := seq & q.mask
	c := q.chunks[idx>>adaptiveChunkShift].Load()
	if c == nil {
		c = q.ensureChunk(idx >> adaptiveChunkShift)
	}
	s := &c.slots[idx&adaptiveChunkMask]
	ch := s.ch
	s.one = m
	s.multi = nil
	s.resps = nil
	s.mark.Store(1)
	q.wakeWriterIfSlept()
	return ch, nil
}

func (q *adaptiveQueue) PutMulti(ctx context.Context, m []Completed, resps []ValkeyResult) (chan ValkeyResult, error) {
	if err := q.acquirePermit(ctx); err != nil {
		return nil, err
	}
	seq := q.write.Add(1) - 1
	idx := seq & q.mask
	c := q.chunks[idx>>adaptiveChunkShift].Load()
	if c == nil {
		c = q.ensureChunk(idx >> adaptiveChunkShift)
	}
	s := &c.slots[idx&adaptiveChunkMask]
	ch := s.ch
	s.one = Completed{}
	s.multi = m
	s.resps = resps
	s.mark.Store(1)
	q.wakeWriterIfSlept()
	return ch, nil
}

// NextWriteCmd should be only called by one dedicated thread.
func (q *adaptiveQueue) NextWriteCmd() (one Completed, multi []Completed, ch chan ValkeyResult) {
	idx := q.read1 & q.mask
	c := q.chunks[idx>>adaptiveChunkShift].Load()
	if c == nil {
		return
	}
	s := &c.slots[idx&adaptiveChunkMask]
	if s.mark.Load() == 1 {
		one, multi, ch = s.one, s.multi, s.ch
		q.read1++
		s.mark.Store(2)
	}
	return
}

// WaitForWrite should be only called by one dedicated thread.
func (q *adaptiveQueue) WaitForWrite() (one Completed, multi []Completed, ch chan ValkeyResult) {
	idx := q.read1 & q.mask
	ci := idx >> adaptiveChunkShift
	si := idx & adaptiveChunkMask
	for {
		if c := q.chunks[ci].Load(); c != nil {
			s := &c.slots[si]
			if s.mark.Load() == 1 {
				one, multi, ch = s.one, s.multi, s.ch
				q.read1++
				s.mark.Store(2)
				return
			}
		}
		// Swap(1) provides a sequential-consistency barrier before re-checking
		// the slot, pairing with wakeWriterIfSlept's Load/Swap(0) after s.mark.Store(1).
		q.writerSlept.Swap(1)
		if c := q.chunks[ci].Load(); c != nil {
			s := &c.slots[si]
			if s.mark.Load() == 1 {
				q.writerSlept.Store(0)
				one, multi, ch = s.one, s.multi, s.ch
				q.read1++
				s.mark.Store(2)
				return
			}
		}
		<-q.writeWake
	}
}

// NextResultCh should be only called by one dedicated thread.
func (q *adaptiveQueue) NextResultCh() (one Completed, multi []Completed, ch chan ValkeyResult, resps []ValkeyResult) {
	idx := q.read2 & q.mask
	c := q.chunks[idx>>adaptiveChunkShift].Load()
	if c == nil {
		return
	}
	s := &c.slots[idx&adaptiveChunkMask]
	if s.mark.Load() == 2 {
		one, multi, ch, resps = s.one, s.multi, s.ch, s.resps
		s.one = Completed{}
		s.multi = nil
		s.resps = nil
		q.pendingSlot = s
	}
	return
}

// FinishResult should be only called by one dedicated thread.
func (q *adaptiveQueue) FinishResult() {
	s := q.pendingSlot
	if s == nil {
		// Flush any deferred permits if _backgroundRead calls FinishResult on
		// an empty poll after a partial batch.
		if pending := q.pendingReleases.Swap(0); pending > 0 {
			q.releasePermits(pending)
		}
		return
	}
	q.pendingSlot = nil
	oldRead2 := q.read2
	q.read2++
	// Clear mark BEFORE releasing the inflight permit so the next lap's
	// producer is guaranteed to observe mark == 0.
	s.mark.Store(0)

	if q.numChunks > 1 {
		// Batched permit release: on mid-chunk completions when the next slot
		// is already written (mark == 2), no waiters are queued, and the queue
		// has ample capacity (numChunks >= 4, i.e. maxCap >= 128), defer the
		// atomic inflight.Add until the chunk boundary or drain edge.
		//
		// Using Add(1) instead of Load()+Store() preserves exact permit
		// accounting if a slow-path waiter concurrently claims a deferred
		// permit via tryClaimPendingRelease() while the reader is blocked.
		if (oldRead2&adaptiveChunkMask) != adaptiveChunkMask && q.numChunks >= 4 && q.fullWaitersCount.Load() == 0 {
			nextIdx := q.read2 & q.mask
			if nextC := q.chunks[nextIdx>>adaptiveChunkShift].Load(); nextC != nil && nextC.slots[nextIdx&adaptiveChunkMask].mark.Load() == 2 {
				q.pendingReleases.Add(1)
				return
			}
		}

		// Atomically take ownership of all un-claimed deferred permits plus
		// this slot's permit so tryClaimPendingRelease() cannot race with
		// our releasePermits / tryDetachExitedChunk accounting.
		pending := q.pendingReleases.Swap(0) + 1

		// Whenever FinishResult exits the final slot of chunk ci, attempt to
		// detach and recycle chunks[ci] using chunkSize+1 total phantom permits
		// so active chunks track actual concurrent in-flight depth instead of
		// leaking across all numChunks entries under N >= 2 concurrent callers.
		//
		// Note: pending (1..adaptiveChunkSize) completed permits are still held
		// inside q.inflight at this point. Using those already-held permits as
		// part of the (chunkSize+1) phantom budget requires adding only
		// (chunkSize + 1 - pending) extra permits, keeping total phantom permits
		// exact without ever double-counting!
		if (oldRead2 & adaptiveChunkMask) == adaptiveChunkMask {
			q.tryDetachExitedChunk((oldRead2&q.mask)>>adaptiveChunkShift, pending)
			return
		}

		rem := q.releasePermits(pending)
		if q.activeChunks.Load() > 1 || q.spareChunks.Load() > 0 {
			if rem >= adaptiveChunkSize {
				q.idleSinceNs = 0
			} else if rem == 0 || q.spareChunks.Load() > 0 {
				now := q.nowFn()
				if q.idleSinceNs == 0 {
					q.idleSinceNs = now
				} else if now-q.idleSinceNs >= int64(q.shrinkIdle) {
					if rem == 0 {
						q.tryShrinkAllWhenEmpty()
					} else {
						// Traffic is low (<= 1 chunk) with parked spares: drop spares
						// directly without needing inflight to drain to 0.
						q.dropAllSpares()
						q.idleSinceNs = 0
					}
				}
			}
		}
		return
	}

	q.releasePermits(q.pendingReleases.Swap(0) + 1)
}

// tryDetachExitedChunk atomically holds chunkSize+1 total phantom permits
// (reusing the `pending` completed permits already accounted for in q.inflight
// plus `extra = chunkSize + 1 - pending` additional permits), detaches
// chunks[ci], recycles it into fastSpare/fastSpare2 (or spares), and releases
// all chunkSize+1 permits in a single atomic Add.
//
// Safety proof (covers BOTH producers and the dedicated writer read1):
//   Let R = oldRead2 + 1 (divisible by chunkSize). All chunkSize slots of
//   chunk ci (R-chunkSize .. R-1) have completed FinishResult (mark == 0).
//   The next sequence number that maps to chunk ci is R + maxCap - chunkSize.
//   Holding chunkSize+1 total phantom permits inside inflight (succeeding iff
//   inflight_after <= maxCap) bounds live producer permits to <= maxCap -
//   chunkSize - 1. Because every live producer has seq >= R and write advances
//   at most once per permit:
//     read1 <= write <= R + maxCap - chunkSize - 1 < R + maxCap - chunkSize.
//   Therefore NEITHER any producer NOR _backgroundWrite (read1 in
//   WaitForWrite/NextWriteCmd) can reference chunk ci while phantom permits
//   are held.
//
// Pre-checks:
//   - Skip when fullWaitersCount > 0 (queue is already saturated).
//   - Skip when real inflight (inflight - pending) > maxDetachInflight: avoids
//     blind inflight.Add spikes that would cause false fullMu backpressure at
//     50–95% utilization and eliminates chunkMu thrash under deep pipelines.
func (q *adaptiveQueue) tryDetachExitedChunk(ci uint64, pending int64) {
	// Total phantom permits needed while detaching ci = adaptiveChunkSize + 1.
	// `pending` of those (1 <= pending <= adaptiveChunkSize) are already held
	// in q.inflight by the completed slots we are releasing right now.
	extra := int64(adaptiveChunkSize+1) - pending
	// Maximum real live producer inflight allowed for detach:
	//   - must leave room for chunkSize+1 total phantom permits (live <= maxCap - chunkSize - 1)
	//   - capped at maxCap/2 so >50% busy connections keep chunks hot.
	// Note: comparing raw inflight - pending <= maxLive uses real live depth!
	maxLive := min(int64(q.maxCap-adaptiveChunkSize-1), int64(q.maxCap/2))
	if q.fullWaitersCount.Load() == 0 {
		curInflight := q.inflight.Load()
		if curInflight-pending <= maxLive {
			q.activePhantoms.Add(extra)
			if q.inflight.Add(extra) <= int64(q.maxCap) {
				if detached := q.chunks[ci].Swap(nil); detached != nil {
					q.activeChunks.Add(-1)
					q.recycleChunk(detached)
				}
				// Trim idle spares if load has stayed <= 1 chunk for shrinkIdle.
				// Note: inflight includes chunkSize+1 total phantom permits here.
				realInflight := q.inflight.Load() - int64(adaptiveChunkSize+1)
				if q.spareChunks.Load() > 0 && realInflight <= adaptiveChunkSize {
					now := q.nowFn()
					if q.idleSinceNs == 0 {
						q.idleSinceNs = now
					} else if now-q.idleSinceNs >= int64(q.shrinkIdle) {
						q.dropAllSpares()
						q.idleSinceNs = 0
					}
				} else if realInflight > adaptiveChunkSize {
					q.idleSinceNs = 0
				}
				// Release all (pending + extra = chunkSize + 1) permits BEFORE
				// clearing activePhantoms so no concurrent producer observing
				// inflated inflight corrupts peakInFlight.
				q.inflight.Add(-int64(adaptiveChunkSize + 1))
				q.activePhantoms.Add(-extra)
				if q.fullWaitersCount.Load() > 0 {
					q.drainWaitersFromAvailablePermits()
				}
				return
			}
			// Concurrent burst pushed inflight past maxCap before our Add landed:
			// roll back only the extra phantom permits before clearing activePhantoms.
			q.inflight.Add(-extra)
			q.activePhantoms.Add(-extra)
		}
	}
	// Release all pending permits (and trim idle spares if low load persisted).
	rem := q.releasePermits(pending)
	if q.spareChunks.Load() > 0 {
		if rem >= adaptiveChunkSize {
			q.idleSinceNs = 0
		} else {
			now := q.nowFn()
			if q.idleSinceNs == 0 {
				q.idleSinceNs = now
			} else if now-q.idleSinceNs >= int64(q.shrinkIdle) {
				q.dropAllSpares()
				q.idleSinceNs = 0
			}
		}
	}
}

func (q *adaptiveQueue) dropAllSpares() {
	q.chunkMu.Lock()
	var freed int64
	if n := len(q.spares); n > 0 {
		clear(q.spares)
		q.spares = nil
		q.spareChunks.Store(0)
		freed += int64(n)
	}
	q.chunkMu.Unlock()
	if freed > 0 {
		q.totalShrinks.Add(freed)
	}
}

// tryShrinkAllWhenEmpty attempts to claim all maxCap phantom permits when the
// queue has just drained to 0 (CAS 0 -> maxCap). If it succeeds, zero producers
// hold permits and write == read1 == read2, so it safely detaches every active
// chunk except the one containing q.read2 and drops all parked spares for GC.
func (q *adaptiveQueue) tryShrinkAllWhenEmpty() {
	phantomDelta := int64(q.maxCap)
	if q.fullWaitersCount.Load() == 0 {
		// Publish activePhantoms BEFORE the CAS to maxCap so any producer that
		// briefly races in cannot observe phantom-inflated inflight with activePhantoms == 0.
		q.activePhantoms.Add(phantomDelta)
		if q.inflight.CompareAndSwap(0, int64(q.maxCap)) {
			keepCi := int((q.read2 & q.mask) >> adaptiveChunkShift)
			kept := q.chunks[keepCi].Load()
			var freed int64
			for i := range q.chunks {
				if i == keepCi {
					continue
				}
				if old := q.chunks[i].Swap(nil); old != nil {
					if kept == nil {
						// Move one existing chunk into keepCi; activeChunks stays unchanged.
						kept = old
						q.chunks[keepCi].Store(kept)
					} else {
						q.activeChunks.Add(-1)
						freed++
					}
				}
			}
			for _, sp := range []*atomic.Pointer[adaptiveChunk]{&q.fastSpare, &q.fastSpare2} {
				if old := sp.Swap(nil); old != nil {
					if kept == nil {
						kept = old
						q.chunks[keepCi].Store(kept)
						q.activeChunks.Add(1)
					} else {
						freed++
					}
				}
			}
			q.chunkMu.Lock()
			if n := len(q.spares); n > 0 {
				if kept == nil {
					kept = q.spares[n-1]
					q.chunks[keepCi].Store(kept)
					q.activeChunks.Add(1)
					n--
				}
				clear(q.spares)
				q.spares = nil
				q.spareChunks.Store(0)
				freed += int64(n)
			}
			q.chunkMu.Unlock()
			if freed > 0 {
				q.totalShrinks.Add(freed)
			}
			q.idleSinceNs = 0

			q.inflight.Add(-int64(q.maxCap))
			q.activePhantoms.Add(-phantomDelta)
			if q.fullWaitersCount.Load() > 0 {
				q.drainWaitersFromAvailablePermits()
			}
			return
		}
		q.activePhantoms.Add(-phantomDelta)
	}
}

type adaptiveQueueStats struct {
	MaxCap           int
	ActiveChunks     int
	SpareChunks      int
	TotalChunksHeld  int
	InFlight         int
	PeakInFlight     int64
	TotalGrows       int64
	TotalShrinks     int64
	TotalFullWaits   int64
	TotalFullCancels int64
}

func (q *adaptiveQueue) stats() adaptiveQueueStats {
	active := int(q.activeChunks.Load())
	spare := int(q.spareChunks.Load())
	if q.fastSpare.Load() != nil {
		spare++
	}
	if q.fastSpare2.Load() != nil {
		spare++
	}
	liveInFlight := max(int(q.inflight.Load()-q.pendingReleases.Load()), 0)
	return adaptiveQueueStats{
		MaxCap:           q.maxCap,
		ActiveChunks:     active,
		SpareChunks:      spare,
		TotalChunksHeld:  active + spare,
		InFlight:         liveInFlight,
		PeakInFlight:     q.peakInFlight.Load(),
		TotalGrows:       q.totalGrows.Load(),
		TotalShrinks:     q.totalShrinks.Load(),
		TotalFullWaits:   q.totalFullWaits.Load(),
		TotalFullCancels: q.totalFullCancels.Load(),
	}
}
