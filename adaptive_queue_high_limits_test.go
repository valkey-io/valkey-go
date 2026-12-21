package valkey

import (
	"context"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/valkey-io/valkey-go/internal/cmds"
)

// BenchmarkAdaptiveQueueMemoryAndGCAtHighFactors measures idle and burst heap
// footprint across 200 connections at 1x..16x default capacity (factor 10..14).
// Implemented as a benchmark so normal `go test -race` runs do not allocate ~2 GiB.
func BenchmarkAdaptiveQueueMemoryAndGCAtHighFactors(b *testing.B) {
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

	measure := func(b *testing.B, build func() []queue, s sc) (heapMiB float64, objs uint64, gcUs float64) {
		runtime.GC()
		runtime.GC()
		var before runtime.MemStats
		runtime.ReadMemStats(&before)

		qs := build()
		for c := range min(s.hotConns, len(qs)) {
			q := qs[c]
			for range s.burstSize {
				if _, err := q.PutOne(context.Background(), cmds.PingCmd); err != nil {
					b.Fatalf("PutOne failed: %v", err)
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

	for _, s := range scenarios {
		variants := []struct {
			name  string
			build func() []queue
		}{
			{fmt.Sprintf("ring_%d", s.factor), func() []queue {
				qs := make([]queue, s.conns)
				for i := range qs {
					qs[i] = newRing(s.factor)
				}
				return qs
			}},
			{fmt.Sprintf("flowbuf_%d", s.factor), func() []queue {
				qs := make([]queue, s.conns)
				for i := range qs {
					qs[i] = newFlowBuffer(s.factor)
				}
				return qs
			}},
			{fmt.Sprintf("adaptive_%d", s.factor), func() []queue {
				qs := make([]queue, s.conns)
				for i := range qs {
					qs[i] = newAdaptiveQueue(s.factor)
				}
				return qs
			}},
		}
		for _, v := range variants {
			b.Run(fmt.Sprintf("%s/%s", s.name, v.name), func(b *testing.B) {
				var h, gc float64
				var o uint64
				for range b.N {
					h, o, gc = measure(b, v.build, s)
				}
				b.ReportMetric(h, "heap-MiB")
				b.ReportMetric(float64(o), "heap-objs")
				b.ReportMetric(gc, "gc-us")
			})
		}
	}
}

// TestAdaptiveQueueHighLimits exercises scaling well past the default 1,024-slot
// ring (factor=10): full-capacity 16,384-slot burst + shrink and 10x saturation
// context cancellation.
func TestAdaptiveQueueHighLimits(t *testing.T) {
	t.Run("BurstAndShrinkAt16384", func(t *testing.T) {
		var now atomic.Int64
		now.Store(1_000_000_000)
		q := newAdaptiveQueueWithOptions(14, 5*time.Second, now.Load) // maxCap = 16384

		const burst = 16384
		wantChunks := burst / adaptiveChunkSize
		t0 := time.Now()
		for range burst {
			if _, err := q.PutOne(context.Background(), cmds.PingCmd); err != nil {
				t.Fatalf("PutOne failed: %v", err)
			}
		}
		growDur := time.Since(t0)

		st := q.stats()
		if st.TotalChunksHeld != wantChunks || st.PeakInFlight != burst {
			t.Fatalf("expected %d chunks and peak 16384, got %+v", wantChunks, st)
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
		if st.TotalChunksHeld != 1 || st.TotalShrinks != int64(wantChunks-1) {
			t.Fatalf("expected shrink back to 1 chunk (%d freed), got %+v", wantChunks-1, st)
		}
		t.Logf("adaptive(14) 16384-slot cold grow=%v (%d chunks), full shrink=%v (%d chunks freed)", growDur, wantChunks, shrinkDur, wantChunks-1)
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

// BenchmarkQueueSustainedEventDriven measures realistic sustained throughput
// and per-operation latency (p50/p99/max) using WaitForWrite() instead of
// runtime.Gosched() busy-spinning, matching pipe.go's writer/reader loops.
func BenchmarkQueueSustainedEventDriven(b *testing.B) {
	impls := []struct {
		name string
		make func(factor int) queue
	}{
		{"ring_10", func(f int) queue { return newRing(f) }},
		{"flowbuf_10", func(f int) queue { return newFlowBuffer(f) }},
		{"adaptive_10", func(f int) queue { return newAdaptiveQueue(f) }},
	}

	cmd := cmds.PingCmd
	okRes := ValkeyResult{val: strmsg('+', "PONG")}

	for _, producers := range []int{16, 64, 256, 1024, 4096} {
		for _, impl := range impls {
			b.Run(fmt.Sprintf("producers_%d/%s", producers, impl.name), func(b *testing.B) {
				q := impl.make(10)
				stop := make(chan struct{})
				var wg sync.WaitGroup
				wg.Add(2)

				// Event-driven writer matching pipe._backgroundWrite:
				// calls WaitForWrite() directly when idle, then drains any
				// burst with NextWriteCmd().
				go func() {
					defer wg.Done()
					for {
						one, multi, _ := q.WaitForWrite()
						if !one.IsEmpty() || multi != nil {
							for {
								one, multi, _ = q.NextWriteCmd()
								if one.IsEmpty() && multi == nil {
									break
								}
							}
						}
						select {
						case <-stop:
							return
						default:
						}
					}
				}()

				// Reader matching pipe._backgroundRead: must always call
				// FinishResult() even when ch == nil so ring releases its
				// per-slot mutex acquired in NextResultCh().
				var writerDone atomic.Bool
				go func() {
					defer wg.Done()
					for {
						one, multi, ch, _ := q.NextResultCh()
						if ch == nil {
							q.FinishResult()
							if writerDone.Load() {
								return
							}
							runtime.Gosched()
							continue
						}
						_ = one
						_ = multi
						ch <- okRes
						q.FinishResult()
					}
				}()

				b.ReportAllocs()
				b.ResetTimer()
				b.SetParallelism(max(producers/runtime.GOMAXPROCS(0), 1))
				b.RunParallel(func(pb *testing.PB) {
					ctx := context.Background()
					for pb.Next() {
						ch, err := q.PutOne(ctx, cmd)
						if err != nil {
							b.Errorf("PutOne failed: %v", err)
							return
						}
						<-ch
					}
				})
				b.StopTimer()
				close(stop)
				// Send one sentinel command to wake writer if parked in WaitForWrite,
				// then read its result so reader drains cleanly.
				ch, _ := q.PutOne(context.Background(), cmd)
				<-ch
				writerDone.Store(true)
				wg.Wait()
			})
		}
	}
}

// BenchmarkQueuePutMultiThroughput measures pipelined PutMulti throughput
// (8 commands per batch, representative of DoMulti / MGET pipelines).
func BenchmarkQueuePutMultiThroughput(b *testing.B) {
	impls := []struct {
		name string
		make func(factor int) queue
	}{
		{"ring_10", func(f int) queue { return newRing(f) }},
		{"flowbuf_10", func(f int) queue { return newFlowBuffer(f) }},
		{"adaptive_10", func(f int) queue { return newAdaptiveQueue(f) }},
	}

	batch := make([]Completed, 8)
	for i := range batch {
		batch[i] = cmds.PingCmd
	}
	resps := make([]ValkeyResult, 8)
	okRes := ValkeyResult{val: strmsg('+', "PONG")}

	for _, producers := range []int{16, 64, 256} {
		for _, impl := range impls {
			b.Run(fmt.Sprintf("producers_%d/%s", producers, impl.name), func(b *testing.B) {
				q := impl.make(10)
				stop := make(chan struct{})
				var wg sync.WaitGroup
				wg.Add(2)

				go func() {
					defer wg.Done()
					for {
						one, multi, _ := q.WaitForWrite()
						if !one.IsEmpty() || multi != nil {
							for {
								one, multi, _ = q.NextWriteCmd()
								if one.IsEmpty() && multi == nil {
									break
								}
							}
						}
						select {
						case <-stop:
							return
						default:
						}
					}
				}()

				var writerDone atomic.Bool
				go func() {
					defer wg.Done()
					for {
						_, _, ch, _ := q.NextResultCh()
						if ch == nil {
							q.FinishResult()
							if writerDone.Load() {
								return
							}
							runtime.Gosched()
							continue
						}
						ch <- okRes
						q.FinishResult()
					}
				}()

				b.ReportAllocs()
				b.ResetTimer()
				b.SetParallelism(max(producers/runtime.GOMAXPROCS(0), 1))
				b.RunParallel(func(pb *testing.PB) {
					ctx := context.Background()
					for pb.Next() {
						ch, err := q.PutMulti(ctx, batch, resps)
						if err != nil {
							b.Errorf("PutMulti failed: %v", err)
							return
						}
						<-ch
					}
				})
				b.StopTimer()
				close(stop)
				ch, _ := q.PutOne(context.Background(), cmds.PingCmd)
				<-ch
				writerDone.Store(true)
				wg.Wait()
			})
		}
	}
}

// BenchmarkAdaptiveQueueSawtoothLifecycle measures the real dynamic cost
// (time and allocations) of burst -> drain -> 30s idle shrink -> regrow cycles.
func BenchmarkAdaptiveQueueSawtoothLifecycle(b *testing.B) {
	cmd := cmds.PingCmd
	ctx := context.Background()
	var now atomic.Int64
	now.Store(1_000_000_000)

	q := newAdaptiveQueueWithOptions(10, 30*time.Second, now.Load)
	const burst = 512 // 16 chunks of 32

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		// Grow from 1 chunk to 16 chunks.
		for range burst {
			_, _ = q.PutOne(ctx, cmd)
		}
		for range burst {
			q.NextWriteCmd()
		}
		for range burst {
			q.NextResultCh()
			q.FinishResult()
		}
		// Advance virtual clock past shrinkIdle and trigger reclamation.
		now.Add(int64(31 * time.Second))
		_, _ = q.PutOne(ctx, cmd)
		q.NextWriteCmd()
		q.NextResultCh()
		q.FinishResult()
	}
	b.ReportMetric(float64(q.totalGrows.Load())/float64(b.N), "grows/cycle")
	b.ReportMetric(float64(q.totalShrinks.Load())/float64(b.N), "shrinks/cycle")
}

// BenchmarkQueueSlowShardDeadlineBurst compares caller deadline overrun and
// zombie backend ops when a slow shard (1 ms/op) is hit by 1,024 callers with
// a 10 ms deadline on a 256-slot queue (4x over-saturation).
func BenchmarkQueueSlowShardDeadlineBurst(b *testing.B) {
	impls := []struct {
		name string
		make func(factor int) queue
	}{
		{"ring_8", func(f int) queue { return newRing(f) }},
		{"flowbuf_8", func(f int) queue { return newFlowBuffer(f) }},
		{"adaptive_8", func(f int) queue { return newAdaptiveQueue(f) }},
	}

	const (
		factor    = 8 // maxCap = 256
		callers   = 1024
		deadline  = 10 * time.Millisecond
		replyStep = 200 * time.Microsecond
	)
	cmd := cmds.PingCmd
	okRes := ValkeyResult{val: strmsg('+', "PONG")}

	for _, impl := range impls {
		b.Run(impl.name, func(b *testing.B) {
			var totalMaxWaitNs, totalP99WaitNs, totalEnqueued int64
			b.ResetTimer()
			for range b.N {
				q := impl.make(factor)
				stop := make(chan struct{})
				var enqueued atomic.Int64
				var bg sync.WaitGroup
				bg.Add(2)

				go func() {
					defer bg.Done()
					for {
						one, multi, _ := q.NextWriteCmd()
						if one.IsEmpty() && multi == nil {
							select {
							case <-stop:
								return
							default:
								runtime.Gosched()
								continue
							}
						}
						enqueued.Add(1)
					}
				}()

				go func() {
					defer bg.Done()
					for {
						_, _, ch, _ := q.NextResultCh()
						if ch == nil {
							q.FinishResult()
							select {
							case <-stop:
								return
							default:
								runtime.Gosched()
								continue
							}
						}
						time.Sleep(replyStep)
						select {
						case ch <- okRes:
						default:
						}
						q.FinishResult()
					}
				}()

				waits := make([]int64, callers)
				var wg sync.WaitGroup
				wg.Add(callers)
				for i := range callers {
					go func(idx int) {
						defer wg.Done()
						ctx, cancel := context.WithTimeout(context.Background(), deadline)
						defer cancel()
						start := time.Now()
						ch, err := q.PutOne(ctx, cmd)
						waits[idx] = time.Since(start).Nanoseconds()
						if err == nil {
							select {
							case <-ch:
							case <-ctx.Done():
							}
						}
					}(i)
				}
				wg.Wait()
				close(stop)
				bg.Wait()

				sort.Slice(waits, func(i, j int) bool { return waits[i] < waits[j] })
				totalP99WaitNs += waits[(callers*99)/100]
				totalMaxWaitNs += waits[callers-1]
				totalEnqueued += enqueued.Load()
			}
			b.ReportMetric(float64(totalP99WaitNs)/float64(b.N)/1e6, "p99_put_ms")
			b.ReportMetric(float64(totalMaxWaitNs)/float64(b.N)/1e6, "max_put_ms")
			b.ReportMetric(float64(totalEnqueued)/float64(b.N), "enqueued/burst")
		})
	}
}
