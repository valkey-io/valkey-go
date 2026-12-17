package valkey

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/cpu"
)

const (
	// adaptiveChunkShift sets each chunk to 16 slots (1 << 4).
	// A single chunk holds 16 lightweight slots (~2 KiB, ~17 heap objects vs
	// ~295 KiB and ~4,097 heap objects for a pre-allocated ring(10)).
	adaptiveChunkShift = 4
	adaptiveChunkSize  = 1 << adaptiveChunkShift
	adaptiveChunkMask  = adaptiveChunkSize - 1

	// defaultAdaptiveShrinkIdle is how long burst-allocated chunks beyond 1
	// must remain in low-depth (<= 1 chunk) traffic before FinishResult
	// detaches them so Go GC can reclaim them.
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
//   - Slots are grouped into 16-slot chunks in []atomic.Pointer[adaptiveChunk].
//     Connections start with 1 chunk (16 slots) and lazily allocate additional
//     chunks only when concurrent in-flight depth exceeds allocated chunks.
//   - In low-QPS mode (activeChunks == 1, inflight <= 16), exiting a chunk
//     hands that chunk through a lock-free 1-slot fastSpare pointer so the next
//     chunk reuses it with zero allocations and zero mutex acquisitions.
//   - In high-QPS / deep-pipeline mode (inflight > 16), active chunks stay
//     pinned in place with zero rotation overhead, matching a fixed ring's
//     cache locality.
//   - Once traffic drops back to idle (inflight == 0) for shrinkIdle, a single
//     quiet command reclaims all excess chunks back to 1 chunk using phantom
//     permits (no hot-path lock).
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

	_           cpu.CacheLinePad
	read2       uint64
	pendingSlot *adaptiveSlot
	idleSinceNs int64 // owned exclusively by single-threaded FinishResult

	// Lock-free 1-slot spare chunk for zero-alloc low-QPS chunk sliding, plus
	// slow-path mutex only when racing to install a new chunk on growth.
	_          cpu.CacheLinePad
	fastSpare  atomic.Pointer[adaptiveChunk]
	chunkMu    sync.Mutex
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
	activeChunks     atomic.Int64
	peakInFlight     atomic.Int64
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

func (q *adaptiveQueue) ensureChunk(ci uint64) *adaptiveChunk {
	if c := q.chunks[ci].Load(); c != nil {
		return c
	}
	// Lock-free fast path: pop the single recycled chunk from low-QPS sliding.
	if recycled := q.fastSpare.Swap(nil); recycled != nil {
		if q.chunks[ci].CompareAndSwap(nil, recycled) {
			q.activeChunks.Add(1)
			return recycled
		}
		// Another producer won the race to install chunks[ci]; return recycled
		// chunk to fastSpare (or let GC collect if fastSpare is already occupied).
		q.fastSpare.CompareAndSwap(nil, recycled)
		if existing := q.chunks[ci].Load(); existing != nil {
			return existing
		}
	}

	q.chunkMu.Lock()
	c := q.chunks[ci].Load()
	if c == nil {
		if recycled := q.fastSpare.Swap(nil); recycled != nil {
			c = recycled
		} else {
			c = newAdaptiveChunk()
			q.totalGrows.Add(1)
		}
		// Must use CompareAndSwap because the lock-free fastSpare path above
		// can install chunks[ci] concurrently without holding chunkMu.
		if q.chunks[ci].CompareAndSwap(nil, c) {
			q.activeChunks.Add(1)
		} else {
			q.fastSpare.CompareAndSwap(nil, c)
			c = q.chunks[ci].Load()
		}
	}
	q.chunkMu.Unlock()
	return c
}

func (q *adaptiveQueue) acquirePermit(ctx context.Context) error {
	// Skip contending on inflight when callers are already queued: preserves
	// FIFO fairness and eliminates cross-core cache-line ping-pong on inflight
	// during heavy over-saturation.
	if q.fullWaitersCount.Load() == 0 {
		n := q.inflight.Add(1)
		if n <= int64(q.maxCap) {
			if cur := q.peakInFlight.Load(); n > cur {
				q.peakInFlight.CompareAndSwap(cur, n)
			}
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

func (q *adaptiveQueue) waitForPermit(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		q.totalFullCancels.Add(1)
		return err
	}

	w := fullWaiterPool.Get().(*fullWaiter)

	q.fullMu.Lock()
	// Check inflight BEFORE publishing fullWaitersCount while holding fullMu.
	// Note: if q.waitHead == nil we try to grab a permit directly; if that
	// fails we push w onto the list and increment fullWaitersCount under
	// fullMu, THEN re-check inflight once more (Dekker ordering against
	// FinishResult's inflight.Add(-...) followed by fullWaitersCount.Load()).
	// Even if a second waiter arrives while waitHead != nil, pushing it and
	// re-checking inflight when inflight < maxCap prevents a lost wakeup if
	// FinishResult cleared phantom permits between waiter 1 and waiter 2.
	q.fullWaitersCount.Add(1)
	if n := q.inflight.Add(1); n <= int64(q.maxCap) {
		if cur := q.peakInFlight.Load(); n > cur {
			q.peakInFlight.CompareAndSwap(cur, n)
		}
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
		q.inflight.Add(-1)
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

// releasePermit releases 1 inflight permit. When waiters are queued it hands
// the permit directly to the head waiter under fullMu (keeping inflight at
// maxCap so no fast-path caller can steal it). Otherwise it takes the lock-free
// inflight-- fast path and re-checks fullWaitersCount for Dekker safety.
func (q *adaptiveQueue) releasePermit() {
	if q.fullWaitersCount.Load() > 0 {
		q.fullMu.Lock()
		if w := q.popWaiterLocked(); w != nil {
			w.ch <- struct{}{}
			// If extra permits are also available (e.g. from phantom-permit
			// release or cancellations), wake remaining waiters too.
			for q.waitHead != nil {
				if n := q.inflight.Add(1); n <= int64(q.maxCap) {
					if cur := q.peakInFlight.Load(); n > cur {
						q.peakInFlight.CompareAndSwap(cur, n)
					}
					next := q.popWaiterLocked()
					next.ch <- struct{}{}
				} else {
					q.inflight.Add(-1)
					break
				}
			}
			q.fullMu.Unlock()
			return
		}
		q.inflight.Add(-1)
		q.fullMu.Unlock()
		return
	}
	q.inflight.Add(-1)
	if q.fullWaitersCount.Load() > 0 {
		q.drainWaitersFromAvailablePermits()
	}
}

// drainWaitersFromAvailablePermits grants free permits (up to maxCap) directly
// to queued waiters. Used after phantom-permit release or when a waiter raced
// with the lock-free releasePermit fast path.
func (q *adaptiveQueue) drainWaitersFromAvailablePermits() {
	q.fullMu.Lock()
	for q.waitHead != nil {
		if n := q.inflight.Add(1); n <= int64(q.maxCap) {
			if cur := q.peakInFlight.Load(); n > cur {
				q.peakInFlight.CompareAndSwap(cur, n)
			}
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
		q.writerSlept.Store(1)
		// Re-check after publishing writerSlept to avoid missed wakeups.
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
		return
	}
	q.pendingSlot = nil
	oldRead2 := q.read2
	q.read2++
	// Clear mark BEFORE releasing the inflight permit so the next lap's
	// producer is guaranteed to observe mark == 0.
	s.mark.Store(0)

	if q.numChunks > 1 {
		active := q.activeChunks.Load()
		if active > 1 {
			cur := q.inflight.Load()
			if cur > adaptiveChunkSize {
				// Still under burst / deep pipeline: stay in pure ring mode.
				q.idleSinceNs = 0
			} else if cur == 1 {
				// Queue is draining to empty: track quiet window and shrink all
				// excess chunks at once once shrinkIdle elapses.
				now := q.nowFn()
				if q.idleSinceNs == 0 {
					q.idleSinceNs = now
				} else if now-q.idleSinceNs >= int64(q.shrinkIdle) {
					q.tryShrinkAllLockedByPermits()
					return
				}
			}
		} else if (oldRead2 & adaptiveChunkMask) == adaptiveChunkMask {
			// Single-chunk low-QPS sliding: detach the exited chunk only when
			// the queue is strictly empty (no other producer holds a permit
			// and no waiter is queued). Use CAS(1, maxCap) so we never inflate
			// inflight past maxCap while another producer is active.
			if q.fullWaitersCount.Load() == 0 && q.inflight.CompareAndSwap(1, int64(q.maxCap)) {
				// Confirm no producer already grabbed a permit and wrote into
				// the queue, AND wait for any concurrent ensureChunk caller to
				// finish before swapping chunks (cannot happen since inflight
				// was 1 and we hold all maxCap permits).
				ci := (oldRead2 & q.mask) >> adaptiveChunkShift
				if detached := q.chunks[ci].Swap(nil); detached != nil {
					q.activeChunks.Add(-1)
					q.fastSpare.Store(detached)
				}
				q.inflight.Add(-int64(q.maxCap))
				if q.fullWaitersCount.Load() > 0 {
					q.drainWaitersFromAvailablePermits()
				}
				return
			}
		}
	}

	q.releasePermit()
}

// tryShrinkAllLockedByPermits releases our own 1 permit AND, if no other
// producers hold permits and no waiters are queued (CAS 1 -> maxCap succeeds),
// detaches every chunk except the one containing q.read2 so Go GC reclaims
// them. Holding all maxCap permits guarantees zero active PutOne/PutMulti
// callers and zero unread slots (write == read1 == read2).
func (q *adaptiveQueue) tryShrinkAllLockedByPermits() {
	if q.fullWaitersCount.Load() == 0 && q.inflight.CompareAndSwap(1, int64(q.maxCap)) {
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
		if q.fastSpare.Swap(nil) != nil {
			freed++
		}
		if freed > 0 {
			q.totalShrinks.Add(freed)
		}
		q.idleSinceNs = 0

		q.inflight.Add(-int64(q.maxCap))
		if q.fullWaitersCount.Load() > 0 {
			q.drainWaitersFromAvailablePermits()
		}
		return
	}
	q.releasePermit()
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
	spare := 0
	if q.fastSpare.Load() != nil {
		spare = 1
	}
	return adaptiveQueueStats{
		MaxCap:           q.maxCap,
		ActiveChunks:     active,
		SpareChunks:      spare,
		TotalChunksHeld:  active + spare,
		InFlight:         int(q.inflight.Load()),
		PeakInFlight:     q.peakInFlight.Load(),
		TotalGrows:       q.totalGrows.Load(),
		TotalShrinks:     q.totalShrinks.Load(),
		TotalFullWaits:   q.totalFullWaits.Load(),
		TotalFullCancels: q.totalFullCancels.Load(),
	}
}
