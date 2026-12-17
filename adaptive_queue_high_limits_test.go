package valkey

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/valkey-io/valkey-go/internal/cmds"
)

// TestAdaptiveQueueHighLimits exercises scaling well past the default 1,024-slot
// ring (factor=10): 2x (2,048 / factor 11), 4x (4,096 / factor 12), 8x (8,192 /
// factor 13), and 16x (16,384 / factor 14). It compares ring, flowBuffer, and
// adaptiveQueue across:
//  1. Idle memory & GC overhead across 200 connections (large cluster client)
//  2. Hot-shard burst (4 hot shards hitting full depth while 196 stay quiet)
//  3. Full-capacity burst & post-idle shrink
//  4. High-concurrency saturation (512, 2048, 4096, 10240 concurrent producers
//     vs ring(10) and adaptive(10/12/14)) including throughput and ctx cancellation
func TestAdaptiveQueueHighLimits(t *testing.T) {
	t.Run("MemoryAndGCAtHighFactors", func(t *testing.T) {
		type sc struct {
			name      string
			factor    int
			conns     int
			hotConns  int
			burstSize int
		}
		// 200 connections simulates a large cluster client with replicas enabled.
		scenarios := []sc{
			{name: "1x_1024_idle_200c", factor: 10, conns: 200, hotConns: 0, burstSize: 0},
			{name: "2x_2048_idle_200c", factor: 11, conns: 200, hotConns: 0, burstSize: 0},
			{name: "4x_4096_idle_200c", factor: 12, conns: 200, hotConns: 0, burstSize: 0},
			{name: "8x_8192_idle_200c", factor: 13, conns: 200, hotConns: 0, burstSize: 0},
			{name: "16x_16384_idle_200c", factor: 14, conns: 200, hotConns: 0, burstSize: 0},
			{name: "4x_4096_4hot_full_200c", factor: 12, conns: 200, hotConns: 4, burstSize: 4096},
			{name: "16x_16384_4hot_full_200c", factor: 14, conns: 200, hotConns: 4, burstSize: 16384},
		}

		measure := func(build func() []queue, s sc) (heapMiB float64, objs uint64, gcUs float64) {
			runtime.GC()
			runtime.GC()
			var before runtime.MemStats
			runtime.ReadMemStats(&before)

			qs := build()
			for c := range min(s.hotConns, len(qs)) {
				q := qs[c]
				for range s.burstSize {
					if _, err := q.PutOne(context.Background(), cmds.PingCmd); err != nil {
						t.Fatalf("PutOne failed: %v", err)
					}
				}
				for range s.burstSize {
					q.NextWriteCmd()
				}
				for range s.burstSize {
					q.NextResultCh()
					q.FinishResult()
				}
			}

			runtime.GC()
			runtime.GC()
			var after runtime.MemStats
			runtime.ReadMemStats(&after)

			const runs = 10
			t0 := time.Now()
			for range runs {
				runtime.GC()
			}
			gcUs = float64(time.Since(t0).Microseconds()) / float64(runs)

			runtime.KeepAlive(qs)
			if after.HeapAlloc > before.HeapAlloc {
				heapMiB = float64(after.HeapAlloc-before.HeapAlloc) / (1024 * 1024)
			}
			if after.HeapObjects > before.HeapObjects {
				objs = after.HeapObjects - before.HeapObjects
			}
			return
		}

		t.Logf("%-26s | %-12s | %10s | %11s | %10s", "Scenario", "Queue", "Heap(MiB)", "HeapObjs", "AvgGC(us)")
		for _, s := range scenarios {
			variants := []struct {
				name  string
				build func() []queue
			}{
				{fmt.Sprintf("ring(%d)", s.factor), func() []queue {
					qs := make([]queue, s.conns)
					for i := range qs {
						qs[i] = newRing(s.factor)
					}
					return qs
				}},
				{fmt.Sprintf("flowbuf(%d)", s.factor), func() []queue {
					qs := make([]queue, s.conns)
					for i := range qs {
						qs[i] = newFlowBuffer(s.factor)
					}
					return qs
				}},
				{fmt.Sprintf("adaptive(%d)", s.factor), func() []queue {
					qs := make([]queue, s.conns)
					for i := range qs {
						qs[i] = newAdaptiveQueue(s.factor)
					}
					return qs
				}},
			}
			for _, v := range variants {
				h, o, gc := measure(v.build, s)
				t.Logf("%-26s | %-12s | %10.2f | %11d | %10.1f", s.name, v.name, h, o, gc)
			}
		}
	})

	t.Run("BurstAndShrinkAt16384", func(t *testing.T) {
		var now atomic.Int64
		now.Store(1_000_000_000)
		q := newAdaptiveQueueWithOptions(14, 5*time.Second, now.Load) // maxCap = 16384 (1024 chunks)

		const burst = 16384
		t0 := time.Now()
		for range burst {
			if _, err := q.PutOne(context.Background(), cmds.PingCmd); err != nil {
				t.Fatalf("PutOne failed: %v", err)
			}
		}
		growDur := time.Since(t0)

		st := q.stats()
		if st.TotalChunksHeld != 1024 || st.PeakInFlight != burst {
			t.Fatalf("expected 1024 chunks and peak 16384, got %+v", st)
		}

		for range burst {
			q.NextWriteCmd()
		}
		for range burst {
			q.NextResultCh()
			q.FinishResult()
		}

		now.Add(int64(6 * time.Second))
		t1 := time.Now()
		_, _ = q.PutOne(context.Background(), cmds.PingCmd)
		q.NextWriteCmd()
		q.NextResultCh()
		q.FinishResult()
		shrinkDur := time.Since(t1)

		st = q.stats()
		if st.TotalChunksHeld != 1 || st.TotalShrinks != 1023 {
			t.Fatalf("expected shrink back to 1 chunk (1023 freed), got %+v", st)
		}
		t.Logf("adaptive(14) 16384-slot cold grow=%v (1024 chunks), full shrink=%v (1023 chunks freed)", growDur, shrinkDur)
	})

	t.Run("OverSaturationContextCancellation", func(t *testing.T) {
		// Push 10x capacity (10,240 concurrent goroutines) into a stalled
		// 1,024-slot queue with 50ms caller timeout while server stalls 250ms.
		const capScale = 10 // 1024 slots
		const totalProducers = 10240
		const stall = 250 * time.Millisecond
		const timeout = 50 * time.Millisecond

		q := newAdaptiveQueue(capScale)
		// Fill all 1024 slots so all subsequent callers hit waitForPermit.
		for range 1 << capScale {
			if _, err := q.PutOne(context.Background(), cmds.PingCmd); err != nil {
				t.Fatalf("prefill failed: %v", err)
			}
		}

		var cancelled, succeeded atomic.Int64
		var maxElapsedNs atomic.Int64
		var wg sync.WaitGroup
		const extra = totalProducers - (1 << capScale) // 9216 waiters
		wg.Add(extra)
		for range extra {
			go func() {
				defer wg.Done()
				ctx, cancel := context.WithTimeout(context.Background(), timeout)
				defer cancel()
				t0 := time.Now()
				_, err := q.PutOne(ctx, cmds.PingCmd)
				el := time.Since(t0).Nanoseconds()
				for {
					cur := maxElapsedNs.Load()
					if el <= cur || maxElapsedNs.CompareAndSwap(cur, el) {
						break
					}
				}
				if err == context.DeadlineExceeded {
					cancelled.Add(1)
				} else if err == nil {
					succeeded.Add(1)
				}
			}()
		}

		time.Sleep(stall)
		// Drain prefilled commands.
		for range 1 << capScale {
			q.NextWriteCmd()
		}
		for range 1 << capScale {
			q.NextResultCh()
			q.FinishResult()
		}
		wg.Wait()

		st := q.stats()
		t.Logf("10x saturation (9216 waiters on full 1024 queue): cancelled=%d succeeded=%d maxCancelLatency=%v fullWaitersRemaining=%d",
			cancelled.Load(), succeeded.Load(), time.Duration(maxElapsedNs.Load()).Round(time.Millisecond), q.fullWaitersCount.Load())
		if cancelled.Load() != extra {
			t.Fatalf("expected all %d excess waiters to cancel cleanly, got cancelled=%d succeeded=%d", extra, cancelled.Load(), succeeded.Load())
		}
		if q.fullWaitersCount.Load() != 0 {
			t.Fatalf("leaked fullWaitersCount=%d", q.fullWaitersCount.Load())
		}
		if st.InFlight != 0 {
			t.Fatalf("leaked inflight=%d", st.InFlight)
		}
	})
}

// BenchmarkQueueHighScaleThroughput tests high producer counts (512, 1024, 2048,
// 4096, 10240) and high queue capacities (factor 10 = 1024, 12 = 4096, 14 = 16384)
// to find saturation, contention, and scaling limits for ring, flowBuffer, and
// adaptiveQueue.
func BenchmarkQueueHighScaleThroughput(b *testing.B) {
	cases := []struct {
		factor    int
		producers int
	}{
		{factor: 10, producers: 512},
		{factor: 10, producers: 1024},
		{factor: 10, producers: 2048},  // 2x ring(10) capacity -> forces queue-full contention!
		{factor: 10, producers: 4096},  // 4x ring(10) capacity
		{factor: 10, producers: 10240}, // 10x ring(10) capacity
		{factor: 12, producers: 2048},  // 2x default depth, fits in 4096 cap
		{factor: 12, producers: 4096},  // 4x default depth, at 4096 cap
		{factor: 14, producers: 4096},  // 4x default depth, fits in 16384 cap
		{factor: 14, producers: 10240}, // 10x default depth, fits in 16384 cap
	}

	impls := []struct {
		name string
		make func(factor int) queue
	}{
		{"ring", func(f int) queue { return newRing(f) }},
		{"flowbuf", func(f int) queue { return newFlowBuffer(f) }},
		{"adaptive", func(f int) queue { return newAdaptiveQueue(f) }},
	}

	for _, c := range cases {
		for _, impl := range impls {
			name := fmt.Sprintf("cap%d_prod%d/%s", 1<<c.factor, c.producers, impl.name)
			b.Run(name, func(b *testing.B) {
				q := impl.make(c.factor)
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
				var remaining atomic.Int64
				remaining.Store(int64(b.N))
				var wg sync.WaitGroup
				wg.Add(c.producers)
				for range c.producers {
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
				b.StopTimer()
				close(stop)
				<-writerDone
				<-readerDone
			})
		}
	}
}

// BenchmarkQueueHighDepthBatch measures pure single-threaded put/write/read
// throughput at 1x, 2x, 4x, 8x, and 16x the default 1,024-slot ring depth
// (depths 1024, 2048, 4096, 8192, 16384) to isolate cache-footprint effects.
func BenchmarkQueueHighDepthBatch(b *testing.B) {
	depths := []struct {
		factor int
		depth  int
	}{
		{factor: 10, depth: 1024},
		{factor: 11, depth: 2048},
		{factor: 12, depth: 4096},
		{factor: 13, depth: 8192},
		{factor: 14, depth: 16384},
	}
	impls := []struct {
		name string
		make func(factor int) queue
	}{
		{"ring", func(f int) queue { return newRing(f) }},
		{"flowbuf", func(f int) queue { return newFlowBuffer(f) }},
		{"adaptive", func(f int) queue { return newAdaptiveQueue(f) }},
	}

	cmd := cmds.PingCmd
	ctx := context.Background()

	for _, d := range depths {
		for _, impl := range impls {
			name := fmt.Sprintf("depth_%d/%s", d.depth, impl.name)
			b.Run(name, func(b *testing.B) {
				q := impl.make(d.factor)
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					for range d.depth {
						_, _ = q.PutOne(ctx, cmd)
					}
					for range d.depth {
						q.NextWriteCmd()
					}
					for range d.depth {
						q.NextResultCh()
						q.FinishResult()
					}
				}
			})
		}
	}
}
