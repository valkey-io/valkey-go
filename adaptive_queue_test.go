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

		// Burst 200 concurrent in-flight commands -> needs ceil(200/16) = 13 chunks.
		const burst = 200
		for i := range burst {
			if _, err := q.PutOne(context.Background(), cmds.NewCompleted([]string{strconv.Itoa(i)})); err != nil {
				t.Fatalf("PutOne %d failed: %v", i, err)
			}
		}
		st := q.stats()
		if st.TotalChunksHeld != 13 || st.PeakInFlight != burst {
			t.Fatalf("expected 13 total chunks and peak 200, got %+v", st)
		}

		// Drain all 200 commands while still inside the shrinkIdle window.
		for range burst {
			q.NextWriteCmd()
		}
		for range burst {
			q.NextResultCh()
			q.FinishResult()
		}
		if st := q.stats(); st.TotalChunksHeld != 13 {
			t.Fatalf("expected chunks retained in spare pool before shrinkIdle elapses, got %+v", st)
		}

		// Advance clock past shrinkIdle and process 1 quiet command -> trims all 12 spare chunks.
		now.Add(int64(6 * time.Second))
		if _, err := q.PutOne(context.Background(), cmds.PingCmd); err != nil {
			t.Fatalf("PutOne after idle failed: %v", err)
		}
		q.NextWriteCmd()
		q.NextResultCh()
		q.FinishResult()

		st = q.stats()
		if st.TotalChunksHeld != 1 || st.TotalShrinks != 12 {
			t.Fatalf("expected shrink back to 1 chunk (12 freed), got %+v", st)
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
		p, mock, _, closeConn := setup(t, ClientOption{
			RingScaleEachConn: 1, // 2-slot cap
			AdaptiveQueue:     true,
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

// TestAdaptiveQueueVsRingMemoryAndGC measures live heap, heap objects,
// and forced GC duration across single-instance, small-cluster, and
// large-cluster connection counts (4, 6, 20, 100, and 200 connections).
func TestAdaptiveQueueVsRingMemoryAndGC(t *testing.T) {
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

	measure := func(label string, build func() []queue, sc scenario) (heapMiB float64, liveObjs uint64, gcUs float64) {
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
					t.Fatalf("%s PutOne failed: %v", label, err)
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

	t.Logf("%-36s | %-12s | %9s | %10s | %9s", "Scenario", "Queue", "Heap(MiB)", "HeapObjs", "AvgGC(us)")
	for _, sc := range scenarios {
		variants := []struct {
			name  string
			build func() []queue
		}{
			{"ring(10)", func() []queue {
				qs := make([]queue, sc.conns)
				for i := range qs {
					qs[i] = newRing(10)
				}
				return qs
			}},
			{"ring(8)", func() []queue {
				qs := make([]queue, sc.conns)
				for i := range qs {
					qs[i] = newRing(8)
				}
				return qs
			}},
			{"flowbuf(10)", func() []queue {
				qs := make([]queue, sc.conns)
				for i := range qs {
					qs[i] = newFlowBuffer(10)
				}
				return qs
			}},
			{"adaptive(10)", func() []queue {
				qs := make([]queue, sc.conns)
				for i := range qs {
					qs[i] = newAdaptiveQueue(10)
				}
				return qs
			}},
		}
		for _, v := range variants {
			// Skip ring(8) for max_burst 1024 since ring(8) capacity is 256.
			if v.name == "ring(8)" && sc.burstSize > 256 {
				continue
			}
			h, o, gc := measure(v.name, v.build, sc)
			t.Logf("%-36s | %-12s | %9.2f | %10d | %9.1f", sc.name, v.name, h, o, gc)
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
