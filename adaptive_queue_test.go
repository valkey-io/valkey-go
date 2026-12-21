package valkey

import (
	"context"
	"fmt"
	"net"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/valkey-io/valkey-go/internal/cmds"
)

func TestAdaptiveQueue(t *testing.T) {
	defer ShouldNotLeak(SetupLeakDetection())

	t.Run("PutOne", func(t *testing.T) {
		q := newAdaptiveQueue(DefaultRingScale)
		size := 5000
		fixture := make(map[string]struct{}, size)
		for i := range size {
			fixture[strconv.Itoa(i)] = struct{}{}
		}

		for cmd := range fixture {
			go q.PutOne(context.Background(), cmds.NewCompleted([]string{cmd}))
		}

		for len(fixture) != 0 {
			cmd1, _, _ := q.NextWriteCmd()
			if cmd1.IsEmpty() {
				runtime.Gosched()
				continue
			}
			cmd2, _, ch, _ := q.NextResultCh()
			q.FinishResult()
			if cmd1.Commands()[0] != cmd2.Commands()[0] {
				t.Fatalf("cmds read by NextWriteCmd and NextResultCh differ: %v vs %v", cmd1.Commands(), cmd2.Commands())
			}
			if ch == nil || len(ch) != 0 {
				t.Fatalf("channel from NextResultCh is broken")
			}
			delete(fixture, cmd1.Commands()[0])
		}
	})

	t.Run("PutMulti", func(t *testing.T) {
		q := newAdaptiveQueue(DefaultRingScale)
		size := 5000
		fixture := make(map[string]struct{}, size)
		for i := range size {
			fixture[strconv.Itoa(i)] = struct{}{}
		}

		base := [][]string{{"a"}, {"b"}, {"c"}, {"d"}}
		for cmd := range fixture {
			go q.PutMulti(context.Background(), cmds.NewMultiCompleted(append([][]string{{cmd}}, base...)), nil)
		}

		for len(fixture) != 0 {
			_, cmd1, _ := q.NextWriteCmd()
			if cmd1 == nil {
				runtime.Gosched()
				continue
			}
			_, cmd2, ch, _ := q.NextResultCh()
			q.FinishResult()
			for j := range cmd1 {
				if cmd1[j].Commands()[0] != cmd2[j].Commands()[0] {
					t.Fatalf("cmds read by NextWriteCmd and NextResultCh differ")
				}
			}
			if ch == nil || len(ch) != 0 {
				t.Fatalf("channel from NextResultCh is broken")
			}
			delete(fixture, cmd1[0].Commands()[0])
		}
	})

	t.Run("NextWriteCmd & NextResultCh", func(t *testing.T) {
		q := newAdaptiveQueue(DefaultRingScale)
		if one, multi, _ := q.NextWriteCmd(); !one.IsEmpty() || multi != nil {
			t.Fatalf("NextWriteCmd should return empty if empty")
		}
		if one, multi, ch, _ := q.NextResultCh(); !one.IsEmpty() || multi != nil || ch != nil {
			t.Fatalf("NextResultCh should return empty if not NextWriteCmd yet")
		} else {
			q.FinishResult()
		}

		q.PutOne(context.Background(), cmds.NewCompleted([]string{"0"}))
		if one, _, _ := q.NextWriteCmd(); len(one.Commands()) == 0 || one.Commands()[0] != "0" {
			t.Fatalf("NextWriteCmd should return next cmd")
		}
		if one, _, ch, _ := q.NextResultCh(); len(one.Commands()) == 0 || one.Commands()[0] != "0" || ch == nil {
			t.Fatalf("NextResultCh should return next cmd after NextWriteCmd")
		} else {
			q.FinishResult()
		}

		q.PutMulti(context.Background(), cmds.NewMultiCompleted([][]string{{"0"}}), nil)
		if _, multi, _ := q.NextWriteCmd(); len(multi) == 0 || multi[0].Commands()[0] != "0" {
			t.Fatalf("NextWriteCmd should return next multi cmd")
		}
		if _, multi, ch, _ := q.NextResultCh(); len(multi) == 0 || multi[0].Commands()[0] != "0" || ch == nil {
			t.Fatalf("NextResultCh should return next multi cmd after NextWriteCmd")
		} else {
			q.FinishResult()
		}
	})

	t.Run("PutOne Wakeup WaitForWrite", func(t *testing.T) {
		q := newAdaptiveQueue(DefaultRingScale)
		if _, _, ch := q.NextWriteCmd(); ch == nil {
			go func() {
				time.Sleep(50 * time.Millisecond)
				q.PutOne(context.Background(), cmds.PingCmd)
			}()
			if one, _, ch := q.WaitForWrite(); ch != nil && one.Commands()[0] == cmds.PingCmd.Commands()[0] {
				return
			}
		}
		t.Fatal("WaitForWrite should wake up on PutOne")
	})

	t.Run("PutMulti Wakeup WaitForWrite", func(t *testing.T) {
		q := newAdaptiveQueue(DefaultRingScale)
		if _, _, ch := q.NextWriteCmd(); ch == nil {
			go func() {
				time.Sleep(50 * time.Millisecond)
				q.PutMulti(context.Background(), []Completed{cmds.PingCmd}, nil)
			}()
			if _, multi, ch := q.WaitForWrite(); ch != nil && multi[0].Commands()[0] == cmds.PingCmd.Commands()[0] {
				return
			}
		}
		t.Fatal("WaitForWrite should wake up on PutMulti")
	})

	t.Run("LowQPSStaysSingleChunk", func(t *testing.T) {
		q := newAdaptiveQueue(DefaultRingScale)
		// Push 500 sequential commands (well beyond 16 slots if indices didn't rewind).
		// Because each drains before exceeding 16 in-flight, activeChunks must stay 1.
		for i := range 500 {
			if _, err := q.PutOne(context.Background(), cmds.NewCompleted([]string{strconv.Itoa(i)})); err != nil {
				t.Fatalf("PutOne failed: %v", err)
			}
			q.NextWriteCmd()
			q.NextResultCh()
			q.FinishResult()
		}
		st := q.stats()
		if st.TotalChunksHeld != 1 || st.TotalGrows != 0 {
			t.Fatalf("expected 1 total chunk held and 0 grows under low QPS, got %+v", st)
		}
	})

	t.Run("BurstGrowAndIdleShrink", func(t *testing.T) {
		var now atomic.Int64
		now.Store(1_000_000_000)
		q := newAdaptiveQueueWithOptions(DefaultRingScale, 5*time.Second, now.Load)

		// Burst 200 concurrent in-flight commands -> needs ceil(200/32) = 7 chunks.
		const burst = 200
		wantChunks := (burst + adaptiveChunkSize - 1) / adaptiveChunkSize
		for i := range burst {
			if _, err := q.PutOne(context.Background(), cmds.NewCompleted([]string{strconv.Itoa(i)})); err != nil {
				t.Fatalf("PutOne %d failed: %v", i, err)
			}
		}
		st := q.stats()
		if st.TotalChunksHeld != wantChunks || st.PeakInFlight != burst {
			t.Fatalf("expected %d total chunks and peak %d, got %+v", wantChunks, burst, st)
		}

		// Drain all 200 commands while still inside the shrinkIdle window.
		// Exiting completed chunks detaches them into fastSpare + spares while
		// the final partial chunk stays active (1 active + wantChunks-1 spares).
		for range burst {
			q.NextWriteCmd()
		}
		for range burst {
			q.NextResultCh()
			q.FinishResult()
		}
		if st := q.stats(); st.ActiveChunks != 1 || st.TotalChunksHeld != wantChunks {
			t.Fatalf("expected 1 active chunk and %d total retained before shrinkIdle elapses, got %+v", wantChunks, st)
		}

		// Advance clock past shrinkIdle and process 1 quiet command -> trims all excess chunks.
		now.Add(int64(6 * time.Second))
		if _, err := q.PutOne(context.Background(), cmds.PingCmd); err != nil {
			t.Fatalf("PutOne after idle failed: %v", err)
		}
		q.NextWriteCmd()
		q.NextResultCh()
		q.FinishResult()

		st = q.stats()
		if st.TotalChunksHeld != 1 || st.TotalShrinks != int64(wantChunks-1) {
			t.Fatalf("expected shrink back to 1 chunk (%d freed), got %+v", wantChunks-1, st)
		}
	})

	t.Run("SteadyConcurrencyDoesNotWalkAllChunks", func(t *testing.T) {
		// Regression test for the N >= 2 chunk-leak bug: N concurrent callers
		// looping across thousands of commands (> 3 full wraps of factor=10)
		// must hold only O(ceil(N/16)) chunks, never all 64 chunks.
		for _, tc := range []struct {
			name            string
			goroutines      int
			cmdsPerWorker   int
			maxTotalChunks  int
			maxActiveChunks int
		}{
			{name: "N=1", goroutines: 1, cmdsPerWorker: 2500, maxTotalChunks: 1, maxActiveChunks: 1},
			{name: "N=2", goroutines: 2, cmdsPerWorker: 1500, maxTotalChunks: 2, maxActiveChunks: 2},
			{name: "N=4", goroutines: 4, cmdsPerWorker: 1000, maxTotalChunks: 2, maxActiveChunks: 2},
			{name: "N=16", goroutines: 16, cmdsPerWorker: 400, maxTotalChunks: 3, maxActiveChunks: 3},
			{name: "N=64", goroutines: 64, cmdsPerWorker: 150, maxTotalChunks: 6, maxActiveChunks: 6},
		} {
			t.Run(tc.name, func(t *testing.T) {
				q := newAdaptiveQueue(DefaultRingScale) // factor=10, 64 chunks max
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
							// Small simulated RTT so multiple goroutines are genuinely in-flight together.
							time.Sleep(50 * time.Microsecond)
							ch <- NewResult(strmsg('+', one.Commands()[0]), nil)
							q.FinishResult()
							continue
						}
						q.FinishResult()
						select {
						case <-stop:
							return
						default:
							runtime.Gosched()
						}
					}
				}()

				var wg sync.WaitGroup
				wg.Add(tc.goroutines)
				for g := range tc.goroutines {
					go func(id int) {
						defer wg.Done()
						for i := range tc.cmdsPerWorker {
							tag := fmt.Sprintf("g%d-%d", id, i)
							ch, err := q.PutOne(context.Background(), cmds.NewCompleted([]string{tag}))
							if err != nil {
								t.Errorf("PutOne failed: %v", err)
								return
							}
							res := <-ch
							if s, _ := res.ToString(); s != tag {
								t.Errorf("mismatched reply: got %q want %q", s, tag)
								return
							}
						}
					}(g)
				}
				wg.Wait()
				close(stop)
				<-writerDone
				<-readerDone

				st := q.stats()
				t.Logf("%s: peakInFlight=%d activeChunks=%d spareChunks=%d totalChunksHeld=%d grows=%d",
					tc.name, st.PeakInFlight, st.ActiveChunks, st.SpareChunks, st.TotalChunksHeld, st.TotalGrows)
				if st.TotalChunksHeld > tc.maxTotalChunks {
					t.Fatalf("%s leaked chunks: totalChunksHeld=%d > max=%d (stats=%+v)", tc.name, st.TotalChunksHeld, tc.maxTotalChunks, st)
				}
				if st.ActiveChunks > tc.maxActiveChunks {
					t.Fatalf("%s leaked active chunks: activeChunks=%d > max=%d (stats=%+v)", tc.name, st.ActiveChunks, tc.maxActiveChunks, st)
				}
			})
		}
	})

	t.Run("WrapAroundBoundaryProducerSafetyAllFactors", func(t *testing.T) {
		// Verify every RingScaleEachConn factor from 1..8 (maxCap=2..256,
		// covering single-chunk factors <=5, exact 2-chunk factor=6 where
		// maxCap-32 == 32, and multi-chunk factors 7..8) under heavy concurrent
		// producers that continuously saturate, wrap, cancel, and cross chunk
		// boundaries. Under -race this directly stresses the chunkSize+1 phantom-permit
		// invariant ensuring no producer or writer can target chunk ci during detach.
		for _, factor := range []int{1, 2, 3, 4, 5, 6, 7, 8} {
			t.Run(fmt.Sprintf("factor_%d_cap_%d", factor, 1<<factor), func(t *testing.T) {
				q := newAdaptiveQueue(factor)
				maxCap := 1 << factor
				producers := max(maxCap*2, 16)
				perProducer := 120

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
				wg.Add(producers)
				for p := range producers {
					go func(id int) {
						defer wg.Done()
						for i := range perProducer {
							tag := fmt.Sprintf("f%d-p%d-%d", factor, id, i)
							var ch chan ValkeyResult
							var err error
							if i%7 == 0 {
								ctx, cancel := context.WithTimeout(context.Background(), 200*time.Microsecond)
								ch, err = q.PutOne(ctx, cmds.NewCompleted([]string{tag}))
								cancel()
								if err != nil {
									continue
								}
							} else {
								ch, err = q.PutOne(context.Background(), cmds.NewCompleted([]string{tag}))
								if err != nil {
									t.Errorf("PutOne failed: %v", err)
									return
								}
							}
							res := <-ch
							if s, _ := res.ToString(); s != tag {
								t.Errorf("slot collision / mismatched reply: got %q want %q", s, tag)
								return
							}
						}
					}(p)
				}
				wg.Wait()
				close(stop)
				<-writerDone
				<-readerDone

				st := q.stats()
				if st.InFlight != 0 {
					t.Fatalf("factor=%d leaked inflight=%d", factor, st.InFlight)
				}
				if q.fullWaitersCount.Load() != 0 {
					t.Fatalf("factor=%d leaked waiters=%d", factor, q.fullWaitersCount.Load())
				}
			})
		}
	})

	t.Run("NearFullBoundarySkipsDetachDeterministically", func(t *testing.T) {
		// Deterministic proof of the exact 2-chunk boundary condition (factor = shift+1):
		// With chunkSize+1 total phantom permits (chunkSize extra):
		//   - When inflight == chunkSize (exiting chunk 0, read1 still in chunk 1):
		//     chunkSize + chunkSize == maxCap -> detaches chunk 0 safely.
		//   - When inflight == chunkSize+1 (exiting chunk 1, read1 already wrapped into chunk 1):
		//     (chunkSize+1) + chunkSize > maxCap -> MUST skip detaching chunk 1.
		factor := adaptiveChunkShift + 1 // exact 2-chunk queue
		q := newAdaptiveQueue(factor)
		maxCap := q.maxCap
		cs := adaptiveChunkSize

		for i := range maxCap - 1 {
			if _, err := q.PutOne(context.Background(), cmds.NewCompleted([]string{strconv.Itoa(i)})); err != nil {
				t.Fatalf("prefill %d failed: %v", i, err)
			}
		}
		for range maxCap - 1 {
			q.NextWriteCmd()
		}
		// Finish slots 0..cs-2; cs remain in-flight (slot cs-1 + slots cs..maxCap-2, read1 in chunk 1).
		for range cs - 1 {
			q.NextResultCh()
			q.FinishResult()
		}
		// Finishing slot cs-1: inflight == cs, cs + cs == maxCap -> MUST detach chunk 0 safely.
		q.NextResultCh()
		q.FinishResult()
		if q.chunks[0].Load() != nil {
			t.Fatalf("expected chunk 0 to detach when inflight == maxCap-chunkSize (%d)", cs)
		}
		if q.chunks[1].Load() == nil {
			t.Fatalf("chunk 1 must remain active")
		}

		// Refill cs+1 slots so chunk 0 re-installs from fastSpare with 0 new allocations.
		growsBefore := q.totalGrows.Load()
		for i := maxCap - 1; i < maxCap+cs; i++ {
			if _, err := q.PutOne(context.Background(), cmds.NewCompleted([]string{strconv.Itoa(i)})); err != nil {
				t.Fatalf("refill %d failed: %v", i, err)
			}
		}
		if q.totalGrows.Load() != growsBefore {
			t.Fatalf("expected zero new allocations when refilling detached chunk 0 from fastSpare")
		}
		for range cs + 1 {
			q.NextWriteCmd()
		}
		// Finish slots cs..maxCap-2 (cs-1 slots); cs+1 remain in-flight and read1 wrapped into chunk 1.
		for range cs - 1 {
			q.NextResultCh()
			q.FinishResult()
		}
		// Finishing slot maxCap-1 MUST skip detaching chunk 1 because inflight == cs+1 > maxCap-cs.
		q.NextResultCh()
		q.FinishResult()
		if q.chunks[1].Load() == nil {
			t.Fatalf("BUG: chunk 1 was detached while read1=%d was already pointing at chunk 1!", q.read1)
		}
		// Also verify a live producer inside chunk 1 succeeds and drains cleanly.
		sentinel := strconv.Itoa(maxCap + cs)
		if _, err := q.PutOne(context.Background(), cmds.NewCompleted([]string{sentinel})); err != nil {
			t.Fatalf("PutOne sentinel failed: %v", err)
		}
		q.NextWriteCmd()
		var gotLast string
		for range cs + 1 {
			one, _, _, _ := q.NextResultCh()
			gotLast = one.Commands()[0]
			q.FinishResult()
		}
		if gotLast != sentinel {
			t.Fatalf("expected last command to be %q, got %q", sentinel, gotLast)
		}
		if q.inflight.Load() != 0 {
			t.Fatalf("expected inflight=0 after full drain, got %d", q.inflight.Load())
		}
	})

	t.Run("SteadyN2SparesReclaimedWithoutIdleToZero", func(t *testing.T) {
		// Reproduces Bug #3: after a burst creates many chunks in q.spares,
		// steady background load (N=3, never hitting inflight==0) MUST still
		// reclaim q.spares after shrinkIdle elapses.
		var now atomic.Int64
		now.Store(1_000_000_000)
		q := newAdaptiveQueueWithOptions(9, 5*time.Second, now.Load) // maxCap=512 (16 chunks of 32)

		// Burst to 320 in-flight (10 chunks allocated -> 7+ land in q.spares on drain).
		const burst = 320
		for i := range burst {
			if _, err := q.PutOne(context.Background(), cmds.NewCompleted([]string{strconv.Itoa(i)})); err != nil {
				t.Fatalf("burst PutOne %d failed: %v", i, err)
			}
		}
		for range burst {
			q.NextWriteCmd()
		}
		// Drain down to N=3 in-flight (NEVER reaching 0!).
		for range burst - 3 {
			q.NextResultCh()
			q.FinishResult()
		}
		if st := q.stats(); st.InFlight != 3 {
			t.Fatalf("expected live InFlight=3, got %+v", st)
		}
		if q.spareChunks.Load() == 0 {
			t.Fatalf("expected detached chunks in q.spares after burst drain, got %+v", q.stats())
		}

		// Run steady N=3 traffic across at least one chunk boundary (inflight
		// stays 3->4->3, never draining to 0). Spares trim either on the
		// non-batched path or at the chunk boundary once shrinkIdle elapses.
		for range adaptiveChunkSize {
			_, _ = q.PutOne(context.Background(), cmds.NewCompleted([]string{"keep1"}))
			q.NextWriteCmd()
			q.NextResultCh()
			q.FinishResult()
		}

		now.Add(int64(6 * time.Second))

		for range adaptiveChunkSize {
			_, _ = q.PutOne(context.Background(), cmds.NewCompleted([]string{"keep2"}))
			q.NextWriteCmd()
			q.NextResultCh()
			q.FinishResult()
		}

		if q.spareChunks.Load() != 0 {
			t.Fatalf("expected q.spares to be reclaimed under steady N=3 load after shrinkIdle, got %+v", q.stats())
		}
		for range 3 {
			q.NextResultCh()
			q.FinishResult()
		}
	})

	t.Run("HighUtilizationNoFalseFullWaitsAndCleanPeakTelemetry", func(t *testing.T) {
		// Reproduces Bugs #2 and #5:
		//  - At 75% utilization on a 4-chunk queue (factor=shift+2), tryDetachExitedChunk
		//    must skip without spiking inflight past maxCap (0 false fullWaits).
		//  - During normal low-QPS boundary detaches (N=2), peakInFlight must never
		//    be inflated by phantom permits.
		q := newAdaptiveQueue(adaptiveChunkShift + 2) // 4 chunks (maxCap=128)
		for range q.maxCap {
			_, _ = q.PutOne(context.Background(), cmds.PingCmd)
			_, _ = q.PutOne(context.Background(), cmds.PingCmd)
			q.NextWriteCmd()
			q.NextWriteCmd()
			q.NextResultCh()
			q.FinishResult()
			q.NextResultCh()
			q.FinishResult()
		}
		if peak := q.peakInFlight.Load(); peak > 2 {
			t.Fatalf("peakInFlight inflated by phantom permits: got %d, want <= 2", peak)
		}

		steady := (q.maxCap * 3) / 4
		for range steady {
			_, _ = q.PutOne(context.Background(), cmds.PingCmd)
			q.NextWriteCmd()
		}
		for range q.maxCap * 2 {
			_, _ = q.PutOne(context.Background(), cmds.PingCmd)
			q.NextWriteCmd()
			q.NextResultCh()
			q.FinishResult()
		}
		if waits := q.totalFullWaits.Load(); waits != 0 {
			t.Fatalf("unexpected false fullWaits at 75%% utilization: got %d, want 0", waits)
		}
		for range steady {
			q.NextResultCh()
			q.FinishResult()
		}
	})

	t.Run("WriterRead1StaleChunkABACannotHappenAtBoundary", func(t *testing.T) {
		// Reproduces the off-by-one phantom-permit ABA hazard when numChunks >= 3
		// (factor = shift+2, 4 chunks):
		//   1. Fill maxCap slots and let _backgroundWrite drain all maxCap so
		//      read1 == maxCap, which maps to ci=0, si=0.
		//   2. Finish slots 0..chunkSize-2; inflight is now maxCap - chunkSize + 1.
		//   3. _backgroundRead finishes slot chunkSize-1 (exiting chunk 0).
		//      With chunkSize+1 total phantom permits, (maxCap-chunkSize+1)+chunkSize
		//      exceeds maxCap, so chunks[0] MUST NOT be detached while read1 is at ci=0.
		q := newAdaptiveQueue(adaptiveChunkShift + 2) // 4 chunks (maxCap=128)
		maxCap := q.maxCap
		cs := adaptiveChunkSize
		for i := range maxCap {
			if _, err := q.PutOne(context.Background(), cmds.NewCompleted([]string{strconv.Itoa(i)})); err != nil {
				t.Fatalf("prefill %d failed: %v", i, err)
			}
		}
		for range maxCap {
			q.NextWriteCmd()
		}
		read1Ci := (q.read1 & q.mask) >> adaptiveChunkShift
		if read1Ci != 0 {
			t.Fatalf("expected read1 to wrap to chunk 0, got %d", read1Ci)
		}
		stalePtr := q.chunks[read1Ci].Load()
		if stalePtr == nil {
			t.Fatal("expected chunks[0] to be live")
		}

		for range cs - 1 {
			q.NextResultCh()
			q.FinishResult()
		}
		q.NextResultCh()
		q.FinishResult()

		if q.chunks[0].Load() != stalePtr {
			t.Fatalf("BUG #1 REPRODUCED: chunks[0] was detached (now %v, fastSpare=%v) while read1=%d was already pointing at chunk 0!",
				q.chunks[0].Load(), q.fastSpare.Load(), q.read1)
		}

		for range maxCap - cs {
			q.NextResultCh()
			q.FinishResult()
		}
	})

	t.Run("PutOneContextDoneWhenFull", func(t *testing.T) {
		q := newAdaptiveQueue(1) // maxCap = 2
		for i := range 2 {
			if _, err := q.PutOne(context.Background(), cmds.NewCompleted([]string{strconv.Itoa(i)})); err != nil {
				t.Fatalf("fill PutOne failed: %v", err)
			}
		}

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		start := time.Now()
		_, err := q.PutOne(ctx, cmds.NewCompleted([]string{"blocked"}))
		elapsed := time.Since(start)
		if err != context.DeadlineExceeded {
			t.Fatalf("expected context.DeadlineExceeded, got %v", err)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("PutOne did not return promptly on ctx deadline: %v", elapsed)
		}

		// Subsequent live waiter must still wake cleanly when space frees.
		woke := make(chan error, 1)
		go func() {
			_, err := q.PutOne(context.Background(), cmds.NewCompleted([]string{"after"}))
			woke <- err
		}()
		time.Sleep(20 * time.Millisecond)

		for range 2 {
			q.NextWriteCmd()
		}
		for range 2 {
			q.NextResultCh()
			q.FinishResult()
		}

		select {
		case err := <-woke:
			if err != nil {
				t.Fatalf("live waiter failed: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("live waiter starved after cancelled waiter")
		}
		q.NextWriteCmd()
		q.NextResultCh()
		q.FinishResult()
	})

	t.Run("PutMultiContextDoneWhenFull", func(t *testing.T) {
		q := newAdaptiveQueue(1) // maxCap = 2
		for i := range 2 {
			if _, err := q.PutMulti(context.Background(), cmds.NewMultiCompleted([][]string{{strconv.Itoa(i)}}), nil); err != nil {
				t.Fatalf("fill PutMulti failed: %v", err)
			}
		}

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		_, err := q.PutMulti(ctx, cmds.NewMultiCompleted([][]string{{"should_fail"}}), nil)
		if err != context.DeadlineExceeded {
			t.Fatalf("expected context.DeadlineExceeded, got %v", err)
		}

		for range 2 {
			q.NextWriteCmd()
		}
		for range 2 {
			q.NextResultCh()
			q.FinishResult()
		}
	})

	t.Run("ConcurrentPipelinesAndWaitersRace", func(t *testing.T) {
		q := newAdaptiveQueue(5) // maxCap = 32, 2 chunks; forces frequent wrap + full-queue waits + cancellations
		const producers = 32
		const perProducer = 200

		stop := make(chan struct{})
		done := make(chan struct{})

		// Dedicated writer goroutine
		go func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				_, _, ch := q.NextWriteCmd()
				if ch == nil {
					runtime.Gosched()
				}
			}
		}()

		// Dedicated reader goroutine
		go func() {
			defer close(done)
			for {
				one, multi, ch, _ := q.NextResultCh()
				if ch != nil {
					if !one.IsEmpty() {
						ch <- NewResult(strmsg('+', one.Commands()[0]), nil)
					} else if len(multi) > 0 {
						ch <- NewResult(strmsg('+', multi[0].Commands()[0]), nil)
					}
					q.FinishResult()
					continue
				}
				q.FinishResult()
				select {
				case <-stop:
					// Drain any final items
					for {
						one, multi, ch, _ := q.NextResultCh()
						if ch == nil {
							q.FinishResult()
							return
						}
						if !one.IsEmpty() {
							ch <- NewResult(strmsg('+', one.Commands()[0]), nil)
						} else if len(multi) > 0 {
							ch <- NewResult(strmsg('+', multi[0].Commands()[0]), nil)
						}
						q.FinishResult()
					}
				default:
					runtime.Gosched()
				}
			}
		}()

		var wg sync.WaitGroup
		for p := range producers {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for i := range perProducer {
					tag := fmt.Sprintf("p%d-%d", id, i)
					if i%10 == 0 {
						ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
						ch, err := q.PutOne(ctx, cmds.NewCompleted([]string{tag}))
						cancel()
						if err != nil {
							continue
						}
						res := <-ch
						if s, _ := res.ToString(); s != tag {
							t.Errorf("mismatched reply: got %q want %q", s, tag)
						}
					} else {
						ch, err := q.PutOne(context.Background(), cmds.NewCompleted([]string{tag}))
						if err != nil {
							t.Errorf("unexpected error: %v", err)
							return
						}
						res := <-ch
						if s, _ := res.ToString(); s != tag {
							t.Errorf("mismatched reply: got %q want %q", s, tag)
						}
					}
				}
			}(p)
		}
		wg.Wait()
		close(stop)
		<-done
	})

	t.Run("PipeCloseOnFullAdaptiveQueue", func(t *testing.T) {
		origQueueType := queueTypeFromEnv
		queueTypeFromEnv = queueTypeAdaptive
		defer func() { queueTypeFromEnv = origQueueType }()

		p, mock, _, closeConn := setup(t, ClientOption{
			RingScaleEachConn: 1, // 2-slot cap
			ConnWriteTimeout:  500 * time.Millisecond,
			Dialer:            net.Dialer{KeepAlive: 500 * time.Millisecond},
		})
		p.background()

		for range 2 {
			go func() { _ = p.Do(context.Background(), cmds.NewCompleted([]string{"GET", "a"})).Error() }()
		}
		for range 2 {
			mock.Expect("GET", "a")
		}
		time.Sleep(50 * time.Millisecond)

		// Also verify a caller with a short deadline fails promptly instead of blocking forever.
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		start := time.Now()
		err := p.Do(ctx, cmds.NewCompleted([]string{"GET", "b"})).Error()
		if err != context.DeadlineExceeded {
			t.Fatalf("expected DeadlineExceeded on full adaptive pipe, got %v", err)
		}
		if time.Since(start) > 500*time.Millisecond {
			t.Fatalf("Do overran ctx deadline on full adaptive pipe: %v", time.Since(start))
		}

		done := make(chan struct{})
		go func() { p.Close(); close(done) }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			closeConn()
			<-done
			t.Fatal("pipe.Close() did not return within 3s on full adaptive queue")
		}
	})

	t.Run("ShrinkUnderConcurrentLoad", func(t *testing.T) {
		var now atomic.Int64
		now.Store(1_000_000_000)
		// Tiny shrinkIdle (1ns) so FinishResult repeatedly exercises shrink/slide
		// while producers fire bursts and quiet gaps concurrently.
		q := newAdaptiveQueueWithOptions(6, time.Nanosecond, now.Load) // maxCap = 64 (4 chunks)

		stop := make(chan struct{})
		done := make(chan struct{})

		go func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, _, ch := q.NextWriteCmd(); ch == nil {
					runtime.Gosched()
				}
			}
		}()

		go func() {
			defer close(done)
			for {
				one, _, ch, _ := q.NextResultCh()
				if ch != nil {
					ch <- NewResult(strmsg('+', one.Commands()[0]), nil)
					now.Add(int64(time.Millisecond))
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
		for p := range 16 {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for i := range 200 {
					if i%25 == 0 {
						time.Sleep(time.Millisecond)
					}
					tag := fmt.Sprintf("s%d-%d", id, i)
					ch, err := q.PutOne(context.Background(), cmds.NewCompleted([]string{tag}))
					if err != nil {
						t.Errorf("PutOne failed: %v", err)
						return
					}
					res := <-ch
					if s, _ := res.ToString(); s != tag {
						t.Errorf("mismatched reply: got %q want %q", s, tag)
					}
				}
			}(p)
		}
		waitDone := make(chan struct{})
		go func() {
			wg.Wait()
			close(waitDone)
		}()
		select {
		case <-waitDone:
		case <-time.After(2 * time.Second):
			t.Fatalf("DEADLOCK: write=%d read1=%d read2=%d inflight=%d waiters=%d activeChunks=%d fastSpare=%v stats=%+v",
				q.write.Load(), q.read1, q.read2, q.inflight.Load(), q.fullWaitersCount.Load(), q.activeChunks.Load(), q.fastSpare.Load() != nil, q.stats())
		}
		close(stop)
		<-done
	})

	t.Run("FullQueueTimeoutOverrunVsRing", func(t *testing.T) {
		// Demonstrate the exact production hazard: when a connection stalls and
		// fills its queue, ring.PutOne ignores ctx.Done() and overruns the
		// caller's 50ms timeout until the stall clears, whereas adaptiveQueue
		// returns context.DeadlineExceeded promptly at ~50ms.
		const capScale = 4 // 16 slots
		const stall = 250 * time.Millisecond
		const callerTimeout = 50 * time.Millisecond

		runCase := func(name string, q queue) (time.Duration, error) {
			for i := range 1 << capScale {
				_, _ = q.PutOne(context.Background(), cmds.NewCompleted([]string{strconv.Itoa(i)}))
			}
			// Simulate server stall that clears after 250ms.
			released := make(chan struct{})
			go func() {
				time.Sleep(stall)
				for range 1 << capScale {
					q.NextWriteCmd()
				}
				for range 1 << capScale {
					q.NextResultCh()
					q.FinishResult()
				}
				close(released)
			}()

			ctx, cancel := context.WithTimeout(context.Background(), callerTimeout)
			defer cancel()
			t0 := time.Now()
			_, err := q.PutOne(ctx, cmds.NewCompleted([]string{"victim"}))
			elapsed := time.Since(t0)

			<-released
			if err == nil {
				q.NextWriteCmd()
				q.NextResultCh()
				q.FinishResult()
			}
			t.Logf("%-14s callerTimeout=%v stall=%v -> PutOne elapsed=%v err=%v", name, callerTimeout, stall, elapsed.Round(time.Millisecond), err)
			return elapsed, err
		}

		ringElapsed, ringErr := runCase("ring(4)", newRing(capScale))
		if ringErr != nil || ringElapsed < 200*time.Millisecond {
			t.Fatalf("expected ring to block past 50ms timeout until 250ms stall cleared, got elapsed=%v err=%v", ringElapsed, ringErr)
		}
		adaptElapsed, adaptErr := runCase("adaptive(4)", newAdaptiveQueue(capScale))
		if adaptErr != context.DeadlineExceeded || adaptElapsed > 150*time.Millisecond {
			t.Fatalf("expected adaptive to fail promptly with DeadlineExceeded, got elapsed=%v err=%v", adaptElapsed, adaptErr)
		}
	})
}

// BenchmarkAdaptiveQueueVsRingMemoryAndGC measures live heap, heap objects,
// and forced GC duration across single-instance, small-cluster, and
// large-cluster connection counts (4, 6, 20, 100, and 200 connections).
// Implemented as a benchmark so normal `go test -race` runs stay fast and bounded.
func BenchmarkAdaptiveQueueVsRingMemoryAndGC(b *testing.B) {
	type scenario struct {
		name      string
		conns     int
		burstConn int // how many connections experience a hot-shard burst
		burstSize int // peak in-flight commands on hot-shard connections
	}
	scenarios := []scenario{
		{name: "idle_4_conns_single_instance", conns: 4, burstConn: 0, burstSize: 0},
		{name: "idle_6_conns_small_cluster", conns: 6, burstConn: 0, burstSize: 0},
		{name: "idle_20_conns_medium_cluster", conns: 20, burstConn: 0, burstSize: 0},
		{name: "idle_100_conns", conns: 100, burstConn: 0, burstSize: 0},
		{name: "idle_200_conns", conns: 200, burstConn: 0, burstSize: 0},
		{name: "low_qps_200_conns_depth4", conns: 200, burstConn: 200, burstSize: 4},
		{name: "hot_shard_200_conns_4hot_depth256", conns: 200, burstConn: 4, burstSize: 256},
		{name: "heavy_all_200_conns_depth256", conns: 200, burstConn: 200, burstSize: 256},
		{name: "max_burst_200_conns_depth1024", conns: 200, burstConn: 200, burstSize: 1024},
	}

	measure := func(b *testing.B, label string, build func() []queue, sc scenario) (heapMiB float64, liveObjs uint64, gcUs float64) {
		runtime.GC()
		runtime.GC()
		var before runtime.MemStats
		runtime.ReadMemStats(&before)

		qs := build()
		// Exercise burst depth on burstConn connections, then drain
		for c := range min(sc.burstConn, len(qs)) {
			q := qs[c]
			for range sc.burstSize {
				if _, err := q.PutOne(context.Background(), cmds.PingCmd); err != nil {
					b.Fatalf("%s PutOne failed: %v", label, err)
				}
			}
			for range sc.burstSize {
				q.NextWriteCmd()
			}
			for range sc.burstSize {
				q.NextResultCh()
				q.FinishResult()
			}
		}

		runtime.GC()
		runtime.GC()
		var after runtime.MemStats
		runtime.ReadMemStats(&after)

		const gcRuns = 10
		t0 := time.Now()
		for range gcRuns {
			runtime.GC()
		}
		gcUs = float64(time.Since(t0).Microseconds()) / float64(gcRuns)

		runtime.KeepAlive(qs)
		var deltaBytes int64
		if after.HeapAlloc > before.HeapAlloc {
			deltaBytes = int64(after.HeapAlloc - before.HeapAlloc)
		}
		var deltaObjs uint64
		if after.HeapObjects > before.HeapObjects {
			deltaObjs = after.HeapObjects - before.HeapObjects
		}
		return float64(deltaBytes) / (1024 * 1024), deltaObjs, gcUs
	}

	for _, sc := range scenarios {
		variants := []struct {
			name  string
			build func() []queue
		}{
			{"ring_10", func() []queue {
				qs := make([]queue, sc.conns)
				for i := range qs {
					qs[i] = newRing(10)
				}
				return qs
			}},
			{"ring_8", func() []queue {
				qs := make([]queue, sc.conns)
				for i := range qs {
					qs[i] = newRing(8)
				}
				return qs
			}},
			{"flowbuf_10", func() []queue {
				qs := make([]queue, sc.conns)
				for i := range qs {
					qs[i] = newFlowBuffer(10)
				}
				return qs
			}},
			{"adaptive_10", func() []queue {
				qs := make([]queue, sc.conns)
				for i := range qs {
					qs[i] = newAdaptiveQueue(10)
				}
				return qs
			}},
		}
		for _, v := range variants {
			// Skip ring(8) for max_burst 1024 since ring(8) capacity is 256.
			if v.name == "ring_8" && sc.burstSize > 256 {
				continue
			}
			b.Run(fmt.Sprintf("%s/%s", sc.name, v.name), func(b *testing.B) {
				var h, gc float64
				var o uint64
				for range b.N {
					h, o, gc = measure(b, v.name, v.build, sc)
				}
				b.ReportMetric(h, "heap-MiB")
				b.ReportMetric(float64(o), "heap-objs")
				b.ReportMetric(gc, "gc-us")
			})
		}
	}
}

// BenchmarkQueueThroughput compares ring(10), ring(8), flowBuffer(10), and
// adaptiveQueue(10) across sequential (1 producer) and pipelined concurrent
// workloads (4, 16, 64, 256 concurrent producers).
func BenchmarkQueueThroughput(b *testing.B) {
	producersList := []int{1, 4, 16, 64, 256}
	impls := []struct {
		name string
		make func() queue
	}{
		{"ring_10", func() queue { return newRing(10) }},
		{"ring_8", func() queue { return newRing(8) }},
		{"flowbuf_10", func() queue { return newFlowBuffer(10) }},
		{"adaptive_10", func() queue { return newAdaptiveQueue(10) }},
	}

	for _, impl := range impls {
		for _, numProducers := range producersList {
			b.Run(fmt.Sprintf("%s/producers_%d", impl.name, numProducers), func(b *testing.B) {
				q := impl.make()
				stop := make(chan struct{})
				writerDone := make(chan struct{})
				readerDone := make(chan struct{})

				// Simulated _backgroundWrite: drain written commands in batches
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

				// Simulated _backgroundRead: fulfill replies in FIFO order
				okRes := NewResult(strmsg('+', "OK"), nil)
				go func() {
					defer close(readerDone)
					for {
						if _, _, ch, _ := q.NextResultCh(); ch != nil {
							ch <- okRes
							q.FinishResult()
							continue
						}
						q.FinishResult()
						select {
						case <-stop:
							return
						default:
							runtime.Gosched()
						}
					}
				}()

				cmd := cmds.PingCmd
				ctx := context.Background()

				b.ReportAllocs()
				b.ResetTimer()
				if numProducers == 1 {
					for range b.N {
						ch, err := q.PutOne(ctx, cmd)
						if err != nil {
							b.Fatal(err)
						}
						<-ch
					}
				} else {
					var remaining atomic.Int64
					remaining.Store(int64(b.N))
					var wg sync.WaitGroup
					wg.Add(numProducers)
					for range numProducers {
						go func() {
							defer wg.Done()
							for remaining.Add(-1) >= 0 {
								ch, err := q.PutOne(ctx, cmd)
								if err != nil {
									return
								}
								<-ch
							}
						}()
					}
					wg.Wait()
				}
				b.StopTimer()
				close(stop)
				<-writerDone
				<-readerDone
			})
		}
	}
}

// BenchmarkQueueSingleThreadPutDrain measures raw queue overhead without
// goroutine wakeup scheduling noise (put N commands, write-drain N, read-drain N).
func BenchmarkQueueSingleThreadPutDrain(b *testing.B) {
	depths := []int{1, 16, 64, 256}
	impls := []struct {
		name string
		make func() queue
	}{
		{"ring_10", func() queue { return newRing(10) }},
		{"flowbuf_10", func() queue { return newFlowBuffer(10) }},
		{"adaptive_10", func() queue { return newAdaptiveQueue(10) }},
	}

	cmd := cmds.PingCmd
	ctx := context.Background()

	for _, impl := range impls {
		for _, depth := range depths {
			b.Run(fmt.Sprintf("%s/batch_%d", impl.name, depth), func(b *testing.B) {
				q := impl.make()
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					for range depth {
						_, _ = q.PutOne(ctx, cmd)
					}
					for range depth {
						q.NextWriteCmd()
					}
					for range depth {
						q.NextResultCh()
						q.FinishResult()
					}
				}
			})
		}
	}
}
