package valkey

import (
	"context"
	"fmt"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/valkey-io/valkey-go/internal/cmds"
)

// TestAdaptiveQueueAdversarial hammers every subtle concurrency, memory-order,
// ABA, cancellation, shrink, and wrap-around hazard in adaptiveQueue under -race.
func TestAdaptiveQueueAdversarial(t *testing.T) {
	defer ShouldNotLeak(SetupLeakDetection())

	// 1. Adversarial WaitForWrite vs concurrent boundary detach + wrap-around.
	// Unlike NextWriteCmd (which returns nil when empty), WaitForWrite blocks
	// inside its sleep/wake loop holding ci/si across writerSlept.Swap(1) and
	// <-writeWake. This directly tests:
	//   - no lost wakeups between WaitForWrite and PutOne/PutMulti
	//   - no stale chunk ABA when FinishResult detaches chunks[ci] at boundaries
	//   - exact 1:1 FIFO correspondence of commands and channels across wraps.
	t.Run("WaitForWriteLostWakeupAndBoundaryChurn", func(t *testing.T) {
		for _, factor := range []int{1, 5, 6, 7} {
			t.Run(fmt.Sprintf("factor_%d", factor), func(t *testing.T) {
				q := newAdaptiveQueueWithOptions(factor, time.Microsecond, nil)
				const producers = 12
				const cmdsPerProducer = 250
				const total = producers * cmdsPerProducer

				writerDone := make(chan struct{})
				readerDone := make(chan struct{})

				go func() {
					defer close(writerDone)
					for range total {
						// Always use blocking WaitForWrite (the real _backgroundWrite path).
						one, multi, ch := q.WaitForWrite()
						if ch == nil || (one.IsEmpty() && len(multi) == 0) {
							t.Errorf("WaitForWrite returned empty command/channel")
							return
						}
					}
				}()

				go func() {
					defer close(readerDone)
					for drained := 0; drained < total; {
						one, multi, ch, resps := q.NextResultCh()
						if ch == nil {
							q.FinishResult()
							runtime.Gosched()
							continue
						}
						if !one.IsEmpty() {
							ch <- NewResult(strmsg('+', one.Commands()[0]), nil)
						} else {
							res := NewResult(strmsg('+', multi[0].Commands()[0]), nil)
							if len(resps) > 0 {
								resps[0] = res
							}
							ch <- res
						}
						q.FinishResult()
						drained++
					}
				}()

				var wg sync.WaitGroup
				wg.Add(producers)
				for p := range producers {
					go func(id int) {
						defer wg.Done()
						for i := range cmdsPerProducer {
							tag := fmt.Sprintf("w%d-%d", id, i)
							// Mix micro-pauses so WaitForWrite actually sleeps and wakes frequently.
							if i%17 == 0 {
								time.Sleep(50 * time.Microsecond)
							}
							if i%3 == 0 {
								resps := make([]ValkeyResult, 1)
								ch, err := q.PutMulti(context.Background(), cmds.NewMultiCompleted([][]string{{tag}}), resps)
								if err != nil {
									t.Errorf("PutMulti failed: %v", err)
									return
								}
								<-ch
								if s, _ := resps[0].ToString(); s != tag {
									t.Errorf("PutMulti mismatch: got %q want %q", s, tag)
									return
								}
							} else {
								ch, err := q.PutOne(context.Background(), cmds.NewCompleted([]string{tag}))
								if err != nil {
									t.Errorf("PutOne failed: %v", err)
									return
								}
								res := <-ch
								if s, _ := res.ToString(); s != tag {
									t.Errorf("PutOne mismatch: got %q want %q", s, tag)
									return
								}
							}
						}
					}(p)
				}

				done := make(chan struct{})
				go func() {
					wg.Wait()
					<-writerDone
					<-readerDone
					close(done)
				}()

				select {
				case <-done:
				case <-time.After(10 * time.Second):
					t.Fatalf("DEADLOCK / LOST WAKEUP in factor=%d: write=%d read1=%d read2=%d inflight=%d writerSlept=%d waiters=%d",
						factor, q.write.Load(), q.read1, q.read2, q.inflight.Load(), q.writerSlept.Load(), q.fullWaitersCount.Load())
				}

				if st := q.stats(); st.InFlight != 0 {
					t.Fatalf("factor=%d leaked inflight=%d", factor, st.InFlight)
				}
			})
		}
	})

	// 2. Adversarial Cancellation Storm: race ctx.Done() against direct permit
	// handoff in releasePermit, waitForPermit, and drainWaitersFromAvailablePermits.
	// Verifies:
	//   - zero leaked permits (final inflight == 0)
	//   - zero leaked waiters (fullWaitersCount == 0, waitHead == waitTail == nil)
	//   - zero lost permits (all non-cancelled live waiters always wake and complete)
	//   - zero double-put to fullWaiterPool / channel corruption across 10,000+ cancels.
	t.Run("CancellationStormVsDirectPermitHandoff", func(t *testing.T) {
		for _, factor := range []int{1, 2, 6} { // maxCap = 2, 4, 64
			t.Run(fmt.Sprintf("factor_%d", factor), func(t *testing.T) {
				q := newAdaptiveQueue(factor)
				cancelWorkers := max(24, (1<<factor)*2)
				liveWorkers := max(8, (1<<factor)/2)
				opsPerWorker := 200
				if factor >= 6 {
					opsPerWorker = 60
				}

				stop := make(chan struct{})
				writerDone := make(chan struct{})
				readerDone := make(chan struct{})

				go func() {
					defer close(writerDone)
					for {
						if _, _, ch := q.NextWriteCmd(); ch != nil {
							continue
						}
						select {
						case <-stop:
							return
						default:
							runtime.Gosched()
						}
					}
				}()

				go func() {
					defer close(readerDone)
					for {
						one, _, ch, _ := q.NextResultCh()
						if ch != nil {
							// Throttle reader slightly so all factors (including factor=6, cap=64)
							// genuinely saturate and pile up cancelling waiters.
							if factor >= 6 && q.read2%16 == 0 {
								time.Sleep(50 * time.Microsecond)
							} else if q.read2%8 == 0 {
								runtime.Gosched()
							}
							ch <- NewResult(strmsg('+', one.Commands()[0]), nil)
							q.FinishResult()
							continue
						}
						q.FinishResult()
						select {
						case <-stop:
							for {
								one, _, ch, _ := q.NextResultCh()
								if ch == nil {
									q.FinishResult()
									return
								}
								ch <- NewResult(strmsg('+', one.Commands()[0]), nil)
								q.FinishResult()
							}
						default:
							runtime.Gosched()
						}
					}
				}()

				var wg sync.WaitGroup
				var cancels atomic.Int64
				var successes atomic.Int64

				// Aggressive cancelling callers racing their cancel() right as permits hand off.
				wg.Add(cancelWorkers)
				for w := range cancelWorkers {
					go func(id int) {
						defer wg.Done()
						for i := range opsPerWorker {
							ctx, cancel := context.WithCancel(context.Background())
							// Randomly cancel asynchronously to hit the exact select race between
							// <-w.ch and <-ctxCh (and the !w.inList rescue path).
							if i%2 == 0 {
								go func() {
									if i%4 == 0 {
										runtime.Gosched()
									}
									cancel()
								}()
							} else {
								ctx, cancel = context.WithTimeout(ctx, time.Duration(1+(i%5))*10*time.Microsecond)
							}
							tag := fmt.Sprintf("c%d-%d", id, i)
							ch, err := q.PutOne(ctx, cmds.NewCompleted([]string{tag}))
							cancel()
							if err != nil {
								cancels.Add(1)
								continue
							}
							successes.Add(1)
							res := <-ch
							if s, _ := res.ToString(); s != tag {
								t.Errorf("mismatched reply after cancel storm: got %q want %q", s, tag)
								return
							}
						}
					}(w)
				}

				// Non-cancelling callers that must never starve or lose a permit.
				wg.Add(liveWorkers)
				for w := range liveWorkers {
					go func(id int) {
						defer wg.Done()
						for i := range opsPerWorker {
							tag := fmt.Sprintf("l%d-%d", id, i)
							ch, err := q.PutOne(context.Background(), cmds.NewCompleted([]string{tag}))
							if err != nil {
								t.Errorf("live PutOne failed: %v", err)
								return
							}
							successes.Add(1)
							res := <-ch
							if s, _ := res.ToString(); s != tag {
								t.Errorf("mismatched live reply: got %q want %q", s, tag)
								return
							}
						}
					}(w)
				}

				done := make(chan struct{})
				go func() {
					wg.Wait()
					close(done)
				}()
				select {
				case <-done:
				case <-time.After(15 * time.Second):
					t.Fatalf("DEADLOCK / PERMIT LEAK in factor=%d: inflight=%d waiters=%d cancels=%d successes=%d",
						factor, q.inflight.Load(), q.fullWaitersCount.Load(), cancels.Load(), successes.Load())
				}

				close(stop)
				<-writerDone
				<-readerDone

				if q.inflight.Load() != 0 {
					t.Fatalf("PERMIT LEAK: final inflight=%d (want 0)", q.inflight.Load())
				}
				if q.fullWaitersCount.Load() != 0 || q.waitHead != nil || q.waitTail != nil {
					t.Fatalf("WAITER LIST CORRUPTION: count=%d head=%v tail=%v",
						q.fullWaitersCount.Load(), q.waitHead, q.waitTail)
				}
				// Verify the queue can still accept full maxCap commands (proves no invisible permit leak).
				for i := range q.maxCap {
					if _, err := q.PutOne(context.Background(), cmds.NewCompleted([]string{strconv.Itoa(i)})); err != nil {
						t.Fatalf("post-storm capacity check PutOne(%d) failed: %v", i, err)
					}
				}
				for range q.maxCap {
					q.NextWriteCmd()
				}
				for range q.maxCap {
					q.NextResultCh()
					q.FinishResult()
				}
				if q.inflight.Load() != 0 {
					t.Fatalf("post-storm drain inflight=%d", q.inflight.Load())
				}
				t.Logf("factor=%d: successes=%d cancels=%d fullWaits=%d fullCancels=%d",
					factor, successes.Load(), cancels.Load(), q.totalFullWaits.Load(), q.totalFullCancels.Load())
			})
		}
	})

	// 3. Adversarial Pre-Cancelled Context Fast Reject:
	// Even when the queue is completely empty, PutOne/PutMulti with an already-cancelled
	// ctx MUST NOT hang, MUST NOT leak permits, and waitForPermit returns ctx.Err() if full.
	t.Run("AlreadyCancelledContextWhenFullAndEmpty", func(t *testing.T) {
		q := newAdaptiveQueue(1) // maxCap = 2
		// Fill queue completely.
		for range 2 {
			_, _ = q.PutOne(context.Background(), cmds.PingCmd)
		}
		cancelled, cancel := context.WithCancel(context.Background())
		cancel()

		for range 50 {
			if _, err := q.PutOne(cancelled, cmds.PingCmd); err != context.Canceled {
				t.Fatalf("expected context.Canceled on full queue, got %v", err)
			}
			if _, err := q.PutMulti(cancelled, []Completed{cmds.PingCmd}, nil); err != context.Canceled {
				t.Fatalf("expected context.Canceled on full PutMulti, got %v", err)
			}
		}
		if q.inflight.Load() != 2 || q.fullWaitersCount.Load() != 0 {
			t.Fatalf("state corrupted after cancelled puts: inflight=%d waiters=%d",
				q.inflight.Load(), q.fullWaitersCount.Load())
		}
		for range 2 {
			q.NextWriteCmd()
			q.NextResultCh()
			q.FinishResult()
		}
		if q.inflight.Load() != 0 {
			t.Fatalf("expected inflight=0, got %d", q.inflight.Load())
		}
	})

	// 4. Adversarial Waiter FIFO Fairness & Rescue Ordering:
	// Queue 4 waiters [W0, W1, W2, W3] while full. Cancel W1 (middle) and W0
	// right as a permit releases; verify W2 receives the permit before W3 and
	// no fast-path barger steals permits while waiters are queued.
	t.Run("WaiterFIFOFairnessAndMiddleUnlink", func(t *testing.T) {
		q := newAdaptiveQueue(1) // maxCap = 2
		for i := range 2 {
			_, _ = q.PutOne(context.Background(), cmds.NewCompleted([]string{fmt.Sprintf("init-%d", i)}))
		}

		order := make(chan string, 8)
		w1Ctx, w1Cancel := context.WithCancel(context.Background())

		startWaiter := func(name string, ctx context.Context) {
			before := q.fullWaitersCount.Load()
			go func() {
				ch, err := q.PutOne(ctx, cmds.NewCompleted([]string{name}))
				if err != nil {
					order <- name + ":err"
					return
				}
				order <- name + ":ok"
				<-ch
			}()
			deadline := time.Now().Add(time.Second)
			for q.fullWaitersCount.Load() == before {
				if time.Now().After(deadline) {
					t.Fatalf("waiter %s did not enqueue", name)
				}
				runtime.Gosched()
			}
		}

		startWaiter("W0", context.Background())
		startWaiter("W1", w1Ctx)
		startWaiter("W2", context.Background())
		startWaiter("W3", context.Background())

		// Cancel middle waiter W1 while it is inside the intrusive list.
		w1Cancel()
		if got := <-order; got != "W1:err" {
			t.Fatalf("expected W1:err, got %s", got)
		}
		if q.fullWaitersCount.Load() != 3 {
			t.Fatalf("expected 3 waiters after middle unlink, got %d", q.fullWaitersCount.Load())
		}

		// Drain 2 initial items -> W0 and W2 must wake in FIFO order (before W3).
		for range 2 {
			q.NextWriteCmd()
			q.NextResultCh()
			q.FinishResult()
		}
		got1 := <-order
		got2 := <-order
		// W0 and W2 both wake; finish one more to wake W3 and drain all.
		for range 2 {
			for {
				if _, _, ch := q.NextWriteCmd(); ch != nil {
					break
				}
				runtime.Gosched()
			}
		}
		one, _, ch, _ := q.NextResultCh()
		ch <- NewResult(strmsg('+', one.Commands()[0]), nil)
		q.FinishResult()
		got3 := <-order

		// Drain remaining 2 items (W2/W0 + W3).
		for range 2 {
			for {
				if _, _, wch := q.NextWriteCmd(); wch != nil {
					break
				}
				if _, _, rch, _ := q.NextResultCh(); rch != nil {
					rch <- NewResult(strmsg('+', "ok"), nil)
					q.FinishResult()
					goto nextDrain
				}
				runtime.Gosched()
			}
			for {
				if _, _, rch, _ := q.NextResultCh(); rch != nil {
					rch <- NewResult(strmsg('+', "ok"), nil)
					q.FinishResult()
					break
				}
				runtime.Gosched()
			}
		nextDrain:
		}

		if (got1 != "W0:ok" && got2 != "W0:ok") || got3 != "W3:ok" {
			t.Fatalf("unexpected FIFO wakeup order: [%s, %s, %s]", got1, got2, got3)
		}
		if q.inflight.Load() != 0 || q.fullWaitersCount.Load() != 0 {
			t.Fatalf("leaked state after FIFO test: inflight=%d waiters=%d", q.inflight.Load(), q.fullWaitersCount.Load())
		}
	})

	// 5. Adversarial Out-of-Order Producer Commit (seq gaps):
	// Producer A gets seq=0 and stalls BEFORE writing slot/mark=1.
	// Producer B gets seq=1 and writes mark=1 immediately.
	// Verifies NextWriteCmd / WaitForWrite strictly respects FIFO sequence order
	// (never skips seq=0 to deliver seq=1 early) and drains cleanly once A finishes.
	// Also tests this across a chunk boundary (seq = chunkSize-1 stalled while
	// seq = chunkSize writes into chunks[1]).
	t.Run("OutOfOrderProducerCommitAcrossChunkBoundary", func(t *testing.T) {
		q := newAdaptiveQueue(adaptiveChunkShift + 2) // 4 chunks
		cs := adaptiveChunkSize

		// Advance write/read1/read2 to chunkSize-1 (last slot of chunk 0).
		for i := range cs - 1 {
			_, _ = q.PutOne(context.Background(), cmds.NewCompleted([]string{strconv.Itoa(i)}))
			q.NextWriteCmd()
			q.NextResultCh()
			q.FinishResult()
		}

		// Simulate Producer A reserving permit + seq=(cs-1) but stalling before mark=1,
		// while Producer B completes PutOne at seq=cs (chunks[1] slot 0).
		if err := q.acquirePermit(context.Background()); err != nil {
			t.Fatalf("manual acquirePermit failed: %v", err)
		}
		seqA := q.write.Add(1) - 1
		if seqA != uint64(cs-1) {
			t.Fatalf("expected seqA=%d, got %d", cs-1, seqA)
		}

		// Producer B writes into chunks[1], slot 0.
		if _, err := q.PutOne(context.Background(), cmds.NewCompleted([]string{"B-next-chunk"})); err != nil {
			t.Fatalf("PutOne B failed: %v", err)
		}
		// Writer MUST see nothing yet because seqA (mark=0) blocks read1.
		if one, _, ch := q.NextWriteCmd(); !one.IsEmpty() || ch != nil {
			t.Fatalf("FIFO violation: NextWriteCmd skipped stalled seqA and returned %v", one.Commands())
		}

		// Start WaitForWrite in background; it must remain blocked until A commits mark=1.
		gotA := make(chan string, 1)
		go func() {
			one, _, _ := q.WaitForWrite()
			gotA <- one.Commands()[0]
		}()
		time.Sleep(15 * time.Millisecond)
		select {
		case v := <-gotA:
			t.Fatalf("WaitForWrite returned %q before seqA committed!", v)
		default:
		}

		// Now Producer A finishes writing slot seqA.
		idxA := seqA & q.mask
		cA := q.chunks[idxA>>adaptiveChunkShift].Load()
		if cA == nil {
			cA = q.ensureChunk(idxA >> adaptiveChunkShift)
		}
		sA := &cA.slots[idxA&adaptiveChunkMask]
		sA.one = cmds.NewCompleted([]string{"A-boundary"})
		sA.mark.Store(1)
		q.wakeWriterIfSlept()

		select {
		case v := <-gotA:
			if v != "A-boundary" {
				t.Fatalf("expected A-boundary first, got %q", v)
			}
		case <-time.After(time.Second):
			t.Fatal("WaitForWrite did not wake after seqA committed")
		}

		// NextWriteCmd must immediately yield B-next-chunk.
		oneB, _, chB := q.NextWriteCmd()
		if chB == nil || oneB.Commands()[0] != "B-next-chunk" {
			t.Fatalf("expected B-next-chunk second, got %v", oneB.Commands())
		}
		// Drain A (exiting chunk 0 boundary -> detaches chunk 0 safely) and B.
		q.NextResultCh()
		q.FinishResult()
		if q.chunks[0].Load() != nil {
			t.Fatalf("expected chunk 0 to detach cleanly after A finished")
		}
		q.NextResultCh()
		q.FinishResult()
		if q.inflight.Load() != 0 {
			t.Fatalf("expected inflight=0, got %d", q.inflight.Load())
		}
	})

	// 6. Adversarial Sawtooth Traffic (Burst -> Low Steady -> Burst -> Idle-to-Zero):
	// Stress-tests repeated grow -> boundary detach -> steady-load spares trim ->
	// full idle shrink -> re-grow across many cycles while verifying accounting
	// invariants (activeChunks + spareChunks == actual allocated chunks, zero leaks,
	// peakInFlight never exceeds actual max concurrency).
	t.Run("SawtoothGrowShrinkAccountingInvariants", func(t *testing.T) {
		var now atomic.Int64
		now.Store(1_000_000_000)
		q := newAdaptiveQueueWithOptions(9, 2*time.Second, now.Load) // maxCap=512 (16 chunks of 32)

		assertChunkAccounting := func(phase string) {
			t.Helper()
			var actualActive int64
			for i := range q.chunks {
				if q.chunks[i].Load() != nil {
					actualActive++
				}
			}
			if got := q.activeChunks.Load(); got != actualActive {
				t.Fatalf("[%s] activeChunks drift: counter=%d actual=%d", phase, got, actualActive)
			}
			q.chunkMu.Lock()
			actualSpares := int64(len(q.spares))
			q.chunkMu.Unlock()
			if got := q.spareChunks.Load(); got != actualSpares {
				t.Fatalf("[%s] spareChunks drift: counter=%d actual=%d", phase, got, actualSpares)
			}
		}

		for cycle := range 5 {
			// Phase A: Burst 300 concurrent commands (~10 chunks).
			const burst = 300
			for i := range burst {
				_, err := q.PutOne(context.Background(), cmds.NewCompleted([]string{fmt.Sprintf("c%d-b%d", cycle, i)}))
				if err != nil {
					t.Fatalf("cycle %d burst PutOne failed: %v", cycle, err)
				}
			}
			assertChunkAccounting(fmt.Sprintf("cycle%d-post-burst", cycle))

			for range burst {
				q.NextWriteCmd()
			}
			// Drain to N=5 (never hits 0).
			for range burst - 5 {
				q.NextResultCh()
				q.FinishResult()
			}
			assertChunkAccounting(fmt.Sprintf("cycle%d-post-partial-drain", cycle))

			// Phase B: Steady N=5 across > shrinkIdle spanning at least 2 chunk
			// boundaries (first boundary arms idleSinceNs, second evaluates >= shrinkIdle)
			// -> q.spares MUST drop to 0 without ever draining to 0.
			for i := range adaptiveChunkSize * 2 {
				now.Add(int64(100 * time.Millisecond))
				_, _ = q.PutOne(context.Background(), cmds.NewCompleted([]string{fmt.Sprintf("c%d-s%d", cycle, i)}))
				q.NextWriteCmd()
				q.NextResultCh()
				q.FinishResult()
			}
			assertChunkAccounting(fmt.Sprintf("cycle%d-post-steady-trim", cycle))
			if q.spareChunks.Load() != 0 {
				t.Fatalf("cycle %d: expected spareChunks==0 after steady N=5 > shrinkIdle, got %+v", cycle, q.stats())
			}

			// Phase C: Drain completely to 0, advance clock past shrinkIdle, run 1 quiet cmd -> TotalChunksHeld == 1.
			for range 5 {
				q.NextResultCh()
				q.FinishResult()
			}
			now.Add(int64(3 * time.Second))
			_, _ = q.PutOne(context.Background(), cmds.PingCmd)
			q.NextWriteCmd()
			q.NextResultCh()
			q.FinishResult()
			assertChunkAccounting(fmt.Sprintf("cycle%d-post-idle-zero", cycle))
			if st := q.stats(); st.TotalChunksHeld != 1 {
				t.Fatalf("cycle %d: expected TotalChunksHeld==1 after idle-to-zero shrink, got %+v", cycle, st)
			}
		}

		if peak := q.peakInFlight.Load(); peak != 300 {
			t.Fatalf("expected exact peakInFlight=300 (no phantom inflation), got %d", peak)
		}
	})

	// 7. Adversarial Concurrent Chunk-Install Race + Boundary Shrink Race:
	// Many goroutines simultaneously wake from idle and land in the exact same
	// unallocated chunk ci while FinishResult is aggressively running shrink/detach
	// on every boundary with shrinkIdle=1ns. Verifies activeChunks never drifts and
	// no chunk is lost or double-counted when ensureChunk loses a CAS race.
	t.Run("ThunderingHerdSameChunkInstallAndShrinkRace", func(t *testing.T) {
		var now atomic.Int64
		now.Store(1_000_000_000)
		q := newAdaptiveQueueWithOptions(7, time.Nanosecond, now.Load) // maxCap=128 (4 chunks of 32)

		stop := make(chan struct{})
		writerDone := make(chan struct{})
		readerDone := make(chan struct{})

		go func() {
			defer close(writerDone)
			for {
				if _, _, ch := q.NextWriteCmd(); ch != nil {
					continue
				}
				select {
				case <-stop:
					return
				default:
					runtime.Gosched()
				}
			}
		}()

		go func() {
			defer close(readerDone)
			for {
				one, _, ch, _ := q.NextResultCh()
				if ch != nil {
					now.Add(int64(time.Millisecond))
					ch <- NewResult(strmsg('+', one.Commands()[0]), nil)
					q.FinishResult()
					continue
				}
				q.FinishResult()
				select {
				case <-stop:
					for {
						one, _, ch, _ := q.NextResultCh()
						if ch == nil {
							q.FinishResult()
							return
						}
						ch <- NewResult(strmsg('+', one.Commands()[0]), nil)
						q.FinishResult()
					}
				default:
					runtime.Gosched()
				}
			}
		}()

		// 40 waves of 32 goroutines launched simultaneously on a barrier.
		for wave := range 40 {
			start := make(chan struct{})
			var wg sync.WaitGroup
			const herd = 32
			wg.Add(herd)
			for g := range herd {
				go func(id int) {
					defer wg.Done()
					<-start
					tag := fmt.Sprintf("w%d-g%d", wave, id)
					ch, err := q.PutOne(context.Background(), cmds.NewCompleted([]string{tag}))
					if err != nil {
						t.Errorf("PutOne failed: %v", err)
						return
					}
					res := <-ch
					if s, _ := res.ToString(); s != tag {
						t.Errorf("reply mismatch: got %q want %q", s, tag)
					}
				}(g)
			}
			close(start)
			wg.Wait()
		}

		close(stop)
		<-writerDone
		<-readerDone

		var actualActive int64
		for i := range q.chunks {
			if q.chunks[i].Load() != nil {
				actualActive++
			}
		}
		if got := q.activeChunks.Load(); got != actualActive {
			t.Fatalf("activeChunks drift after thundering herd: counter=%d actual=%d", got, actualActive)
		}
		q.chunkMu.Lock()
		actualSpares := int64(len(q.spares))
		q.chunkMu.Unlock()
		if got := q.spareChunks.Load(); got != actualSpares {
			t.Fatalf("spareChunks drift after thundering herd: counter=%d actual=%d", got, actualSpares)
		}
		if q.inflight.Load() != 0 {
			t.Fatalf("inflight leaked: %d", q.inflight.Load())
		}
		if peak := q.peakInFlight.Load(); peak > 32 {
			t.Fatalf("peakInFlight inflated above herd size 32: got %d", peak)
		}
	})

	// 8. Adversarial Tiny & Large Factors + Repeated Idle FinishResult No-Op:
	// Verifies factor <= 0 (defaults to DefaultRingScale), factor=1..5 (numChunks==1),
	// factor=12 (maxCap=4096, 128 chunks), and calling FinishResult when pendingSlot==nil.
	t.Run("ExtremeFactorsAndIdempotentFinishResult", func(t *testing.T) {
		for _, tc := range []struct {
			factor     int
			wantMaxCap int
		}{
			{factor: -3, wantMaxCap: 1 << DefaultRingScale},
			{factor: 0, wantMaxCap: 1 << DefaultRingScale},
			{factor: 1, wantMaxCap: 2},
			{factor: 4, wantMaxCap: 16},
			{factor: 5, wantMaxCap: 32},
			{factor: 6, wantMaxCap: 64},
			{factor: 12, wantMaxCap: 4096},
		} {
			q := newAdaptiveQueue(tc.factor)
			if q.maxCap != tc.wantMaxCap {
				t.Fatalf("factor=%d: maxCap=%d want %d", tc.factor, q.maxCap, tc.wantMaxCap)
			}
			// Repeated FinishResult with nil pendingSlot must be safe no-ops.
			for range 5 {
				q.FinishResult()
			}
			if q.inflight.Load() != 0 {
				t.Fatalf("factor=%d: nil FinishResult mutated inflight=%d", tc.factor, q.inflight.Load())
			}
			// Round-trip > 2 full wraps (capped for factor=12).
			rounds := min(tc.wantMaxCap*3, 5000)
			for i := range rounds {
				tag := strconv.Itoa(i)
				_, err := q.PutOne(context.Background(), cmds.NewCompleted([]string{tag}))
				if err != nil {
					t.Fatalf("factor=%d round %d PutOne failed: %v", tc.factor, i, err)
				}
				oneW, _, chW := q.NextWriteCmd()
				oneR, _, chR, _ := q.NextResultCh()
				q.FinishResult()
				if chW != chR || oneW.Commands()[0] != tag || oneR.Commands()[0] != tag {
					t.Fatalf("factor=%d round %d mismatch: W=%v R=%v", tc.factor, i, oneW.Commands(), oneR.Commands())
				}
			}
			if st := q.stats(); st.InFlight != 0 || st.TotalChunksHeld != 1 || st.TotalGrows != 0 {
				t.Fatalf("factor=%d low-QPS invariant broken: %+v", tc.factor, st)
			}
		}
	})

	// 9. Adversarial Sequence Counter High-Bit Wrap (uint64 wraparound simulation):
	// Seeds write/read1/read2 near math.MaxUint64 - 40 so sequence numbers wrap
	// cleanly through 0 across a chunk boundary without breaking bitmask indexing.
	t.Run("Uint64SequenceWrapAroundZero", func(t *testing.T) {
		q := newAdaptiveQueue(6) // maxCap=64, 2 chunks of 32
		const startSeq = ^uint64(0) - 40
		q.write.Store(startSeq)
		q.read1 = startSeq
		q.read2 = startSeq
		// Place active chunk at the starting chunk index.
		startCi := (startSeq & q.mask) >> adaptiveChunkShift
		if q.chunks[startCi].Load() == nil {
			q.chunks[startCi].Store(newAdaptiveChunk())
			q.activeChunks.Add(1)
		}

		// Pump 128 commands across the uint64 overflow boundary at depth=40.
		const depth = 40
		for i := range depth {
			_, err := q.PutOne(context.Background(), cmds.NewCompleted([]string{strconv.Itoa(i)}))
			if err != nil {
				t.Fatalf("wrap prefill %d failed: %v", i, err)
			}
			q.NextWriteCmd()
		}
		for i := depth; i < 160; i++ {
			one, _, _, _ := q.NextResultCh()
			if got, want := one.Commands()[0], strconv.Itoa(i-depth); got != want {
				t.Fatalf("wrap mismatch at %d: got %q want %q", i, got, want)
			}
			q.FinishResult()
			_, err := q.PutOne(context.Background(), cmds.NewCompleted([]string{strconv.Itoa(i)}))
			if err != nil {
				t.Fatalf("wrap PutOne %d failed: %v", i, err)
			}
			q.NextWriteCmd()
		}
		for i := 160 - depth; i < 160; i++ {
			one, _, _, _ := q.NextResultCh()
			if got, want := one.Commands()[0], strconv.Itoa(i); got != want {
				t.Fatalf("wrap drain mismatch at %d: got %q want %q", i, got, want)
			}
			q.FinishResult()
		}
		if q.inflight.Load() != 0 {
			t.Fatalf("expected inflight=0 after uint64 wrap, got %d", q.inflight.Load())
		}
		if q.write.Load() != q.read1 || q.read1 != q.read2 {
			t.Fatalf("pointer mismatch after uint64 wrap: write=%d read1=%d read2=%d", q.write.Load(), q.read1, q.read2)
		}
	})

	// 10. Adversarial Batched Permit Release Edge Cases:
	// Exercises deferred pendingReleases across:
	//   - mid-chunk drain stopping before chunk boundary (empty FinishResult poll flushes)
	//   - full-queue saturation arriving mid-batch (fullWaitersCount > 0 flushes immediately)
	//   - chunk-boundary detach reusing pendingReleases in the chunkSize+1 phantom budget
	//   - peakInFlight staying uninflated while pendingReleases > 0.
	t.Run("BatchedPermitReleaseFlushAndPeakAccuracy", func(t *testing.T) {
		q := newAdaptiveQueue(8) // maxCap = 256 (8 chunks of 32 -> numChunks >= 4 enables batching)
		const n = 50             // spans 1 full chunk (32) + 18 slots of chunk 1

		for i := range n {
			if _, err := q.PutOne(context.Background(), cmds.NewCompleted([]string{strconv.Itoa(i)})); err != nil {
				t.Fatalf("PutOne %d failed: %v", i, err)
			}
		}
		for range n {
			q.NextWriteCmd()
		}
		// Finish 10 slots mid-chunk: next slot has mark==2 so pendingReleases batches.
		for range 10 {
			q.NextResultCh()
			q.FinishResult()
		}
		if got := q.pendingReleases.Load(); got != 10 {
			t.Fatalf("expected 10 batched pendingReleases mid-chunk, got %d", got)
		}
		if st := q.stats(); st.InFlight != n-10 {
			t.Fatalf("expected live InFlight=%d while batched, got %+v", n-10, st)
		}
		// Put 10 more commands while 10 releases are still deferred:
		// real concurrency never exceeds n (50), so peakInFlight must stay <= 50.
		for i := range 10 {
			if _, err := q.PutOne(context.Background(), cmds.NewCompleted([]string{fmt.Sprintf("extra-%d", i)})); err != nil {
				t.Fatalf("extra PutOne %d failed: %v", i, err)
			}
			q.NextWriteCmd()
		}
		if peak := q.peakInFlight.Load(); peak > n {
			t.Fatalf("peakInFlight inflated by deferred pendingReleases: got %d, want <= %d", peak, n)
		}
		// Finish through chunk boundary (22 more to reach slot 31): boundary flushes all pending.
		for range 22 {
			q.NextResultCh()
			q.FinishResult()
		}
		if got := q.pendingReleases.Load(); got != 0 {
			t.Fatalf("expected pendingReleases==0 after chunk boundary, got %d", got)
		}
		// Drain remaining 28 slots to idle: final slot sees next mark!=2 and flushes to exact inflight==0.
		for range 28 {
			q.NextResultCh()
			q.FinishResult()
		}
		if q.pendingReleases.Load() != 0 || q.inflight.Load() != 0 {
			t.Fatalf("expected 0 pendingReleases and 0 inflight after drain, got pending=%d inflight=%d",
				q.pendingReleases.Load(), q.inflight.Load())
		}
	})

	// 11. Deferred pendingReleases + slow in-flight reply: when FinishResult
	// batches 20 releases and then blocks waiting for reply #21 (slow command),
	// new producers filling the queue to exact maxCap must reclaim those 20
	// deferred permits via tryClaimPendingRelease() instead of blocking or
	// hitting DeadlineExceeded while slots are actually free.
	t.Run("BatchedPendingReleasesReclaimedUnderSlowReply", func(t *testing.T) {
		for _, factor := range []int{7, 10} { // maxCap=128 (4 chunks) and maxCap=1024 (32 chunks)
			q := newAdaptiveQueue(factor)
			maxCap := q.maxCap
			const fastBatch = 20

			// Enqueue 21 commands and write all 21 to the wire (mark == 2).
			for i := range fastBatch + 1 {
				if _, err := q.PutOne(context.Background(), cmds.NewCompleted([]string{fmt.Sprintf("init-%d", i)})); err != nil {
					t.Fatalf("factor=%d init PutOne %d failed: %v", factor, i, err)
				}
				q.NextWriteCmd()
			}

			// Complete the first 20 fast replies: slot 20 has mark==2 so all 20
			// permits are deferred inside pendingReleases.
			for range fastBatch {
				q.NextResultCh()
				q.FinishResult()
			}
			if got := q.pendingReleases.Load(); got != fastBatch {
				t.Fatalf("factor=%d expected pendingReleases=%d, got %d", factor, fastBatch, got)
			}

			// Now reply #21 stalls on the server. Fill the remaining (maxCap - 1)
			// slots using tight deadlines: every single one MUST succeed without
			// waiting for reply #21!
			for i := range maxCap - 1 {
				ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
				_, err := q.PutOne(ctx, cmds.NewCompleted([]string{fmt.Sprintf("fill-%d", i)}))
				cancel()
				if err != nil {
					t.Fatalf("factor=%d PutOne #%d (of %d free slots) falsely blocked/failed with pendingReleases=%d inflight=%d: %v",
						factor, i, maxCap-1, q.pendingReleases.Load(), q.inflight.Load(), err)
				}
			}
			if got := q.pendingReleases.Load(); got != 0 {
				t.Fatalf("factor=%d expected all deferred permits reclaimed (pendingReleases=0), got %d", factor, got)
			}
			if got := q.inflight.Load(); got != int64(maxCap) {
				t.Fatalf("factor=%d expected inflight=%d at exact full capacity, got %d", factor, maxCap, got)
			}

			// One more command (maxCap+1) MUST now block and honor its deadline.
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
			_, err := q.PutOne(ctx, cmds.PingCmd)
			cancel()
			if err != context.DeadlineExceeded {
				t.Fatalf("factor=%d expected DeadlineExceeded at maxCap+1, got %v", factor, err)
			}

			// Unblock reply #21 and drain all maxCap commands cleanly.
			for range maxCap - 1 {
				q.NextWriteCmd()
			}
			for range maxCap {
				q.NextResultCh()
				q.FinishResult()
			}
			if q.inflight.Load() != 0 || q.pendingReleases.Load() != 0 {
				t.Fatalf("factor=%d expected clean drain (inflight=0, pending=0), got inflight=%d pending=%d",
					factor, q.inflight.Load(), q.pendingReleases.Load())
			}
		}
	})
}

// TestPipeAdaptiveFullScaleCloseAndError verifies pipe.go integration with
// adaptiveQueue at RingScaleEachConn=10 (maxCap=1024, 32 chunks — exercising
// boundary detach and batched pendingReleases end-to-end over real pipe loops).
func TestPipeAdaptiveFullScaleCloseAndError(t *testing.T) {
	t.Run("CloseOnFullScale10SilentConnection", func(t *testing.T) {
		defer ShouldNotLeak(SetupLeakDetection())
		old := queueTypeFromEnv
		queueTypeFromEnv = queueTypeAdaptive
		defer func() { queueTypeFromEnv = old }()

		p, mock, _, closeConn := setup(t, ClientOption{
			RingScaleEachConn: 10, // maxCap=1024, numChunks=32
			ConnWriteTimeout:  500 * time.Millisecond,
		})
		p.background()

		aq, ok := p.queue.(*adaptiveQueue)
		if !ok || aq.numChunks != 32 {
			t.Fatalf("expected 32-chunk adaptiveQueue, got %T", p.queue)
		}

		// Fill all 1024 slots against a silent peer.
		var wg sync.WaitGroup
		wg.Add(aq.maxCap)
		for range aq.maxCap {
			go func() {
				defer wg.Done()
				_ = p.Do(context.Background(), cmds.NewCompleted([]string{"GET", "a"})).Error()
			}()
		}
		for range aq.maxCap {
			mock.Expect("GET", "a")
		}
		time.Sleep(50 * time.Millisecond)

		done := make(chan struct{})
		go func() { p.Close(); close(done) }()

		select {
		case <-done:
		case <-time.After(3 * time.Second):
			closeConn()
			<-done
			t.Fatal("pipe.Close() did not return within 3s on full 1024-slot adaptiveQueue")
		}
		wg.Wait()
	})

	t.Run("ConnErrorDrainsFullScale10QueueAndWaiters", func(t *testing.T) {
		defer ShouldNotLeak(SetupLeakDetection())
		old := queueTypeFromEnv
		queueTypeFromEnv = queueTypeAdaptive
		defer func() { queueTypeFromEnv = old }()

		p, mock, _, closeConn := setup(t, ClientOption{
			RingScaleEachConn: 10, // maxCap=1024, numChunks=32
			ConnWriteTimeout:  500 * time.Millisecond,
		})
		p.background()

		aq := p.queue.(*adaptiveQueue)
		const extraWaiters = 32
		total := aq.maxCap + extraWaiters

		var wg sync.WaitGroup
		wg.Add(total)
		for range total {
			go func() {
				defer wg.Done()
				_ = p.Do(context.Background(), cmds.NewCompleted([]string{"GET", "a"})).Error()
			}()
		}
		for range aq.maxCap {
			mock.Expect("GET", "a")
		}
		time.Sleep(50 * time.Millisecond)

		// Kill connection: background loops must error out, drain all 1024
		// in-flight slots, and unblock all 32 excess waiters cleanly.
		closeConn()

		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("excess waiters did not unblock within 3s after connection error on full 1024-slot adaptiveQueue")
		}
		p.Close()
	})
}

// TestAdaptiveQueueColdThunderingHerd slams a fresh 1-chunk queue (factor=10)
// with 256 concurrent producers exceeding maxCap (1,280 total commands > 1,024)
// simultaneously under -race.
func TestAdaptiveQueueColdThunderingHerd(t *testing.T) {
	defer ShouldNotLeak(SetupLeakDetection())

	q := newAdaptiveQueue(10)
	const producers = 256
	const cmdsPerProducer = 5 // 1,280 total (> 1,024 maxCap)
	const total = producers * cmdsPerProducer

	start := make(chan struct{})
	writerDone := make(chan struct{})
	readerDone := make(chan struct{})

	go func() {
		defer close(writerDone)
		for range total {
			q.WaitForWrite()
		}
	}()

	go func() {
		defer close(readerDone)
		okRes := ValkeyResult{val: strmsg('+', "OK")}
		for drained := 0; drained < total; {
			_, _, ch, _ := q.NextResultCh()
			if ch == nil {
				q.FinishResult()
				runtime.Gosched()
				continue
			}
			ch <- okRes
			q.FinishResult()
			drained++
		}
	}()

	var wg sync.WaitGroup
	wg.Add(producers)
	for range producers {
		go func() {
			defer wg.Done()
			<-start
			for range cmdsPerProducer {
				ch, err := q.PutOne(context.Background(), cmds.PingCmd)
				if err != nil {
					t.Errorf("PutOne failed: %v", err)
					return
				}
				<-ch
			}
		}()
	}

	close(start)
	wg.Wait()
	<-writerDone
	<-readerDone

	st := q.stats()
	t.Logf("Cold 256p herd (1,280 cmds): grows=%d waits=%d peak=%d held=%d inflight=%d",
		st.TotalGrows, st.TotalFullWaits, st.PeakInFlight, st.TotalChunksHeld, st.InFlight)
	if st.InFlight != 0 {
		t.Fatalf("leaked inflight=%d", st.InFlight)
	}
}
