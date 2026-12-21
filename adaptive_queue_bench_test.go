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

type queueBenchImpl struct {
	name string
	make func(factor int) queue
}

var allQueueBenchImpls = []queueBenchImpl{
	{"ring", func(f int) queue { return newRing(f) }},
	{"flowbuf", func(f int) queue { return newFlowBuffer(f) }},
	{"adaptive", func(f int) queue { return newAdaptiveQueue(f) }},
}

// BenchmarkQueueMemoryAndGC measures live heap, heap objects, and forced GC
// duration across single-instance, small-cluster, large-cluster (4..200 conns),
// and high-factor (factor=10..14, 1x..16x default capacity) topologies.
func BenchmarkQueueMemoryAndGC(b *testing.B) {
	type scenario struct {
		name      string
		factor    int
		conns     int
		burstConn int
		burstSize int
	}
	scenarios := []scenario{
		// Standard factor=10 across connection counts and workload profiles
		{name: "idle_4c_single", factor: 10, conns: 4, burstConn: 0, burstSize: 0},
		{name: "idle_6c_small_cluster", factor: 10, conns: 6, burstConn: 0, burstSize: 0},
		{name: "idle_20c_medium_cluster", factor: 10, conns: 20, burstConn: 0, burstSize: 0},
		{name: "idle_100c", factor: 10, conns: 100, burstConn: 0, burstSize: 0},
		{name: "idle_200c", factor: 10, conns: 200, burstConn: 0, burstSize: 0},
		{name: "low_qps_200c_depth4", factor: 10, conns: 200, burstConn: 200, burstSize: 4},
		{name: "hot_shard_200c_4hot_depth256", factor: 10, conns: 200, burstConn: 4, burstSize: 256},
		{name: "heavy_200c_depth256", factor: 10, conns: 200, burstConn: 200, burstSize: 256},
		{name: "max_burst_200c_depth1024", factor: 10, conns: 200, burstConn: 200, burstSize: 1024},
		// High-factor scaling (2x..16x default capacity, 200 connections)
		{name: "2x_2048_idle_200c", factor: 11, conns: 200, burstConn: 0, burstSize: 0},
		{name: "4x_4096_idle_200c", factor: 12, conns: 200, burstConn: 0, burstSize: 0},
		{name: "8x_8192_idle_200c", factor: 13, conns: 200, burstConn: 0, burstSize: 0},
		{name: "16x_16384_idle_200c", factor: 14, conns: 200, burstConn: 0, burstSize: 0},
		{name: "4x_4096_4hot_full_200c", factor: 12, conns: 200, burstConn: 4, burstSize: 4096},
		{name: "16x_16384_4hot_full_200c", factor: 14, conns: 200, burstConn: 4, burstSize: 16384},
	}

	measure := func(b *testing.B, label string, build func() []queue, sc scenario) (heapMiB float64, liveObjs uint64, gcUs float64) {
		runtime.GC()
		runtime.GC()
		var before runtime.MemStats
		runtime.ReadMemStats(&before)

		qs := build()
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
		if after.HeapAlloc > before.HeapAlloc {
			heapMiB = float64(after.HeapAlloc-before.HeapAlloc) / (1024 * 1024)
		}
		if after.HeapObjects > before.HeapObjects {
			liveObjs = after.HeapObjects - before.HeapObjects
		}
		return heapMiB, liveObjs, gcUs
	}

	for _, sc := range scenarios {
		for _, im := range allQueueBenchImpls {
			b.Run(fmt.Sprintf("%s/%s_%d", sc.name, im.name, sc.factor), func(b *testing.B) {
				var h, gc float64
				var o uint64
				build := func() []queue {
					qs := make([]queue, sc.conns)
					for i := range qs {
						qs[i] = im.make(sc.factor)
					}
					return qs
				}
				for range b.N {
					h, o, gc = measure(b, im.name, build, sc)
				}
				b.ReportMetric(h, "heap-MiB")
				b.ReportMetric(float64(o), "heap-objs")
				b.ReportMetric(gc, "gc-us")
			})
		}
	}
}

// BenchmarkQueueThroughput compares ring, flowBuffer, and adaptiveQueue across:
//   - EventDriven: WaitForWrite() writer + reader matching pipe.go (16..4096 producers)
//   - PutMulti: pipelined 8-command batches matching DoMulti / MGET (16..256 producers)
//   - HighScale: spin-poll writer/reader across cap 1024..16384 and 512..10240 producers
//   - SingleThreadBatch: raw put/write/read overhead without scheduling noise (1..16384 depth)
func BenchmarkQueueThroughput(b *testing.B) {
	cmd := cmds.PingCmd
	okRes := ValkeyResult{val: strmsg('+', "PONG")}
	ctx := context.Background()

	b.Run("EventDriven", func(b *testing.B) {
		for _, producers := range []int{16, 64, 256, 1024, 4096} {
			for _, im := range allQueueBenchImpls {
				b.Run(fmt.Sprintf("producers_%d/%s_10", producers, im.name), func(b *testing.B) {
					q := im.make(10)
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
					ch, _ := q.PutOne(ctx, cmd)
					<-ch
					writerDone.Store(true)
					wg.Wait()
				})
			}
		}
	})

	b.Run("PutMulti", func(b *testing.B) {
		batch := make([]Completed, 8)
		for i := range batch {
			batch[i] = cmd
		}
		resps := make([]ValkeyResult, 8)

		for _, producers := range []int{16, 64, 256} {
			for _, im := range allQueueBenchImpls {
				b.Run(fmt.Sprintf("producers_%d/%s_10", producers, im.name), func(b *testing.B) {
					q := im.make(10)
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
					ch, _ := q.PutOne(ctx, cmd)
					<-ch
					writerDone.Store(true)
					wg.Wait()
				})
			}
		}
	})

	b.Run("HighScale", func(b *testing.B) {
		cases := []struct {
			factor    int
			producers int
		}{
			{factor: 10, producers: 1},
			{factor: 10, producers: 64},
			{factor: 10, producers: 512},
			{factor: 10, producers: 1024},
			{factor: 10, producers: 2048},
			{factor: 10, producers: 4096},
			{factor: 10, producers: 10240},
			{factor: 12, producers: 4096},
			{factor: 14, producers: 10240},
		}

		for _, c := range cases {
			for _, im := range allQueueBenchImpls {
				b.Run(fmt.Sprintf("cap%d_prod%d/%s", 1<<c.factor, c.producers, im.name), func(b *testing.B) {
					q := im.make(c.factor)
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

					b.ReportAllocs()
					b.ResetTimer()
					if c.producers == 1 {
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
					}
					b.StopTimer()
					close(stop)
					<-writerDone
					<-readerDone
				})
			}
		}
	})

	b.Run("SingleThreadBatch", func(b *testing.B) {
		depths := []struct {
			factor int
			depth  int
		}{
			{factor: 10, depth: 1},
			{factor: 10, depth: 16},
			{factor: 10, depth: 64},
			{factor: 10, depth: 256},
			{factor: 10, depth: 1024},
			{factor: 12, depth: 4096},
			{factor: 14, depth: 16384},
		}

		for _, d := range depths {
			for _, im := range allQueueBenchImpls {
				b.Run(fmt.Sprintf("depth_%d/%s", d.depth, im.name), func(b *testing.B) {
					q := im.make(d.factor)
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
	})
}

// BenchmarkQueueSlowShardDeadlineBurst compares caller deadline overrun and
// zombie backend ops when a slow shard (200us/reply) is hit by 1,024 callers
// with a 10ms deadline on a 256-slot queue (4x over-saturation).
func BenchmarkQueueSlowShardDeadlineBurst(b *testing.B) {
	const (
		factor    = 8 // maxCap = 256
		callers   = 1024
		deadline  = 10 * time.Millisecond
		replyStep = 200 * time.Microsecond
	)
	cmd := cmds.PingCmd
	okRes := ValkeyResult{val: strmsg('+', "PONG")}

	for _, im := range allQueueBenchImpls {
		b.Run(fmt.Sprintf("%s_%d", im.name, factor), func(b *testing.B) {
			var totalMaxWaitNs, totalP99WaitNs, totalEnqueued int64
			b.ResetTimer()
			for range b.N {
				q := im.make(factor)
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

// BenchmarkQueueWorstCases benchmarks the worst-case lifecycle and contention
// workloads for adaptiveQueue head-to-head against ring and flowBuffer:
//   - Sawtooth_Full1024_RegrowEveryCycle: burst 1024 -> drain -> >30s shrink -> regrow
//   - HalfCapWave_384to544_ChunkMuSpill: waves crossing maxCap/2 overflowing fastSpares
//   - ColdConnection_Immediate1024Burst: fresh queue slammed with 1,024 commands
//   - OscillatingSaturation_64p_Cap64: 64 producers pinned on the cap=64 waiter edge
//   - ColdThunderingHerd_128p_1024cmds: 128 goroutines slamming a fresh 1-chunk queue
func BenchmarkQueueWorstCases(b *testing.B) {
	cmd := cmds.PingCmd
	okRes := ValkeyResult{val: strmsg('+', "PONG")}
	ctx := context.Background()

	b.Run("Sawtooth_Full1024_RegrowEveryCycle", func(b *testing.B) {
		for _, im := range allQueueBenchImpls {
			b.Run(im.name, func(b *testing.B) {
				var now atomic.Int64
				now.Store(int64(time.Second))
				var q queue
				if im.name == "adaptive" {
					q = newAdaptiveQueueWithOptions(10, 30*time.Second, now.Load)
				} else {
					q = im.make(10)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					for range 1024 {
						_, _ = q.PutOne(ctx, cmd)
					}
					for range 1024 {
						q.NextWriteCmd()
					}
					for range 1024 {
						q.NextResultCh()
						q.FinishResult()
					}
					now.Add(int64(31 * time.Second))
					_, _ = q.PutOne(ctx, cmd)
					q.NextWriteCmd()
					q.NextResultCh()
					q.FinishResult()
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*1025), "ns/cmd")
			})
		}
	})

	b.Run("HalfCapWave_384to544_ChunkMuSpill", func(b *testing.B) {
		const baseDepth = 384
		const waveSize = 160
		for _, im := range allQueueBenchImpls {
			b.Run(im.name, func(b *testing.B) {
				q := im.make(10)
				for range baseDepth {
					_, _ = q.PutOne(ctx, cmd)
					q.NextWriteCmd()
				}
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					for range waveSize {
						_, _ = q.PutOne(ctx, cmd)
					}
					for range waveSize {
						q.NextWriteCmd()
					}
					for range waveSize {
						q.NextResultCh()
						q.FinishResult()
					}
				}
				b.StopTimer()
				for range baseDepth {
					q.NextResultCh()
					q.FinishResult()
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*waveSize), "ns/cmd")
			})
		}
	})

	b.Run("ColdConnection_Immediate1024Burst", func(b *testing.B) {
		for _, im := range allQueueBenchImpls {
			b.Run(im.name, func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					q := im.make(10)
					for range 1024 {
						_, _ = q.PutOne(ctx, cmd)
					}
					for range 1024 {
						q.NextWriteCmd()
					}
					for range 1024 {
						q.NextResultCh()
						q.FinishResult()
					}
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*1024), "ns/cmd")
			})
		}
	})

	b.Run("OscillatingSaturation_64p_Cap64", func(b *testing.B) {
		const factor = 6
		const producers = 64
		for _, im := range allQueueBenchImpls {
			b.Run(im.name, func(b *testing.B) {
				q := im.make(factor)
				stop := make(chan struct{})
				var writerDone atomic.Bool
				var wg sync.WaitGroup
				wg.Add(2)

				go func() {
					defer wg.Done()
					for {
						one, multi, _ := q.WaitForWrite()
						if one.IsEmpty() && multi == nil {
							return
						}
						select {
						case <-stop:
							return
						default:
						}
					}
				}()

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
				ch, _ := q.PutOne(ctx, cmd)
				<-ch
				writerDone.Store(true)
				wg.Wait()
			})
		}
	})

	b.Run("ColdThunderingHerd_128p_1024cmds", func(b *testing.B) {
		const producers = 128
		const cmdsPerProducer = 8
		const total = producers * cmdsPerProducer
		for _, im := range allQueueBenchImpls {
			b.Run(im.name, func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					q := im.make(10)
					var bg sync.WaitGroup
					bg.Add(2)
					go func() {
						defer bg.Done()
						for range total {
							q.WaitForWrite()
						}
					}()
					go func() {
						defer bg.Done()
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

					var pwg sync.WaitGroup
					pwg.Add(producers)
					for range producers {
						go func() {
							defer pwg.Done()
							for range cmdsPerProducer {
								ch, err := q.PutOne(ctx, cmd)
								if err != nil {
									b.Errorf("PutOne failed: %v", err)
									return
								}
								<-ch
							}
						}()
					}
					pwg.Wait()
					bg.Wait()
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*total), "ns/cmd")
			})
		}
	})
}
