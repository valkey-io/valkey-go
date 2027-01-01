package valkey

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func test(t *testing.T, storeFn func() CacheStore) {
	t.Run("Flight and Update", func(t *testing.T) {
		var err error
		var now = time.Now()
		var store = storeFn()

		v, e := store.Flight("key", "cmd", time.Millisecond*100, now)
		if v.typ != 0 || e != nil {
			t.Fatal("first flight should return empty ValkeyMessage and nil CacheEntry")
		}

		v, e = store.Flight("key", "cmd", time.Millisecond*100, now)
		if v.typ != 0 || e == nil {
			t.Fatal("flights before Update should return empty ValkeyMessage and non-nil CacheEntry")
		}

		store.Delete([]ValkeyMessage{strmsg('+', "key")}) // Delete should not affect pending CacheEntry

		v2, e2 := store.Flight("key", "cmd", time.Millisecond*100, now)
		if v2.typ != 0 || e != e2 {
			t.Fatal("flights before Update should return empty ValkeyMessage and the same CacheEntry, not be affected by Delete")
		}

		v = strmsg('+', "val")
		v.setExpireAt(now.Add(time.Second).UnixMilli())
		if pttl := store.Update("key", "cmd", v); pttl < now.Add(90*time.Millisecond).UnixMilli() || pttl > now.Add(100*time.Millisecond).UnixMilli() {
			t.Fatal("Update should return a desired pttl")
		}

		v2, err = e.Wait(context.Background())
		if v2.typ != v.typ || v2.string() != v.string() || err != nil {
			t.Fatal("unexpected cache response")
		}
		if pttl := v2.CachePXAT(); pttl < now.Add(90*time.Millisecond).UnixMilli() || pttl > now.Add(100*time.Millisecond).UnixMilli() {
			t.Fatal("CachePXAT should return a desired pttl")
		}

		v2, _ = store.Flight("key", "cmd", time.Millisecond*100, now)
		if v2.typ != v.typ || v2.string() != v.string() {
			t.Fatal("flights after Update should return updated ValkeyMessage")
		}
		if pttl := v2.CachePXAT(); pttl < now.Add(90*time.Millisecond).UnixMilli() || pttl > now.Add(100*time.Millisecond).UnixMilli() {
			t.Fatal("CachePXAT should return a desired pttl")
		}

		store.Delete([]ValkeyMessage{strmsg('+', "key")})
		v, e = store.Flight("key", "cmd", time.Millisecond*100, now)
		if v.typ != 0 || e != nil {
			t.Fatal("flights after Delete should return empty ValkeyMessage and nil CacheEntry")
		}
	})

	t.Run("Flight and Cancel", func(t *testing.T) {
		var err error
		var now = time.Now()
		var store = storeFn()

		v, e := store.Flight("key", "cmd", time.Millisecond*100, now)
		if v.typ != 0 || e != nil {
			t.Fatal("first flight should return empty ValkeyMessage and nil CacheEntry")
		}

		v, e = store.Flight("key", "cmd", time.Millisecond*100, now)
		if v.typ != 0 || e == nil {
			t.Fatal("flights before Update should return empty ValkeyMessage and non-nil CacheEntry")
		}

		store.Delete([]ValkeyMessage{strmsg('+', "key")}) // Delete should not affect pending CacheEntry

		v2, e2 := store.Flight("key", "cmd", time.Millisecond*100, now)
		if v2.typ != 0 || e != e2 {
			t.Fatal("flights before Update should return empty ValkeyMessage and the same CacheEntry, not be affected by Delete")
		}

		store.Cancel("key", "cmd", errors.New("err"))

		v2, err = e.Wait(context.Background())
		if err.Error() != "err" {
			t.Fatal("unexpected cache response")
		}

		v, e = store.Flight("key", "cmd", time.Millisecond*100, now)
		if v.typ != 0 || e != nil {
			t.Fatal("flights after Cancel should return empty ValkeyMessage and nil CacheEntry")
		}
	})

	t.Run("Flight and Delete", func(t *testing.T) {
		var now = time.Now()
		var store = storeFn()

		for _, deletions := range [][]ValkeyMessage{
			{strmsg('+', "key")},
			nil,
		} {
			store.Flight("key", "cmd1", time.Millisecond*100, now)
			store.Flight("key", "cmd2", time.Millisecond*100, now)
			store.Update("key", "cmd1", strmsg('+', "val"))
			store.Update("key", "cmd2", strmsg('+', "val"))

			store.Delete(deletions)

			if v, e := store.Flight("key", "cmd1", time.Millisecond*100, now); v.typ != 0 || e != nil {
				t.Fatal("flight after delete should return empty ValkeyMessage and nil CacheEntry")
			}

			if v, e := store.Flight("key", "cmd2", time.Millisecond*100, now); v.typ != 0 || e != nil {
				t.Fatal("flight after delete should return empty ValkeyMessage and nil CacheEntry")
			}
		}
	})

	t.Run("Flight and TTL", func(t *testing.T) {
		var now = time.Now()
		var store = storeFn()

		v, e := store.Flight("key", "cmd", time.Second, now)
		if v.typ != 0 || e != nil {
			t.Fatal("first flight should return empty ValkeyMessage and nil CacheEntry")
		}

		v = strmsg('+', "val")
		v.setExpireAt(now.Add(time.Millisecond).UnixMilli())
		store.Update("key", "cmd", v)

		v, e = store.Flight("key", "cmd", time.Second, now.Add(time.Millisecond))
		if v.typ != 0 || e != nil {
			t.Fatal("flight after TTL should return empty ValkeyMessage and nil CacheEntry")
		}
	})

	t.Run("Flight and Close", func(t *testing.T) {
		var now = time.Now()
		var store = storeFn()

		_, _ = store.Flight("key", "cmd", time.Millisecond*100, now)
		_, e := store.Flight("key", "cmd", time.Millisecond*100, now)

		store.Close(errors.New("err"))

		if _, err := e.Wait(context.Background()); err.Error() != "err" {
			t.Fatal("unexpected cache response")
		}

		_, e = store.Flight("key", "cmd", time.Millisecond*100, now)
		if e != nil {
			t.Fatal("flight after Close should return empty ValkeyMessage and nil CacheEntry")
		}
	})

	t.Run("Flight timeout", func(t *testing.T) {
		var now = time.Now()
		var store = storeFn()

		_, _ = store.Flight("key", "cmd", time.Millisecond*100, now)
		_, e := store.Flight("key", "cmd", time.Millisecond*100, now)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := e.Wait(ctx); err != context.Canceled {
			t.Fatal("Wait should honor context")
		}
	})
}

func TestCacheStore(t *testing.T) {
	t.Run("LRUCacheStore", func(t *testing.T) {
		test(t, func() CacheStore {
			return newLRU(CacheStoreOption{CacheSizeEachConn: DefaultCacheBytes})
		})
	})
	t.Run("SimpleCache", func(t *testing.T) {
		test(t, func() CacheStore {
			return NewSimpleCacheAdapter(&simple{store: map[string]ValkeyMessage{}})
		})
	})
}

type simple struct {
	store map[string]ValkeyMessage
}

func (s *simple) Get(key string) ValkeyMessage {
	return s.store[key]
}

func (s *simple) Set(key string, val ValkeyMessage) {
	s.store[key] = val
}

func (s *simple) Del(key string) {
	delete(s.store, key)
}

func (s *simple) Flush() {
	s.store = nil
}

// batchedStore is a BatchedCacheStore written the way a store outside this package would be:
// Flights does what Flight does for each request, in order. It counts the calls of Flight and Flights.
type batchedStore struct {
	CacheStore
	flight  atomic.Int64
	flights atomic.Int64
}

func (s *batchedStore) Flight(key, cmd string, ttl time.Duration, now time.Time) (ValkeyMessage, CacheEntry) {
	s.flight.Add(1)
	return s.CacheStore.Flight(key, cmd, ttl, now)
}

func (s *batchedStore) Flights(now time.Time, reqs []FlightRequest, resps []FlightResponse) {
	s.flights.Add(1)
	for i, r := range reqs {
		resps[i].Value, resps[i].Entry = s.CacheStore.Flight(r.Key, r.Cmd, r.TTL, now)
	}
}

func newSimpleAdapter() BatchedCacheStore {
	return NewSimpleCacheAdapter(&simple{store: map[string]ValkeyMessage{}}).(BatchedCacheStore)
}

// TestSimpleCacheAdapterFlights checks that the Flights of NewSimpleCacheAdapter is Flight for a batch.
func TestSimpleCacheAdapterFlights(t *testing.T) {
	now := time.Now()
	ttl := time.Second
	reqs := func(keys ...string) []FlightRequest {
		rs := make([]FlightRequest, len(keys))
		for i, k := range keys {
			rs[i] = FlightRequest{Key: k, Cmd: "cmd", TTL: ttl}
		}
		return rs
	}
	fill := func(store CacheStore, key, val string) {
		if v, e := store.Flight(key, "cmd", ttl, now); v.typ != 0 || e != nil {
			t.Fatalf("expected a miss for %s", key)
		}
		m := strmsg('+', val)
		m.setExpireAt(now.Add(ttl).UnixMilli())
		store.Update(key, "cmd", m)
	}

	t.Run("Hit Pending Miss and Repeated", func(t *testing.T) {
		store := newSimpleAdapter()
		fill(store, "hit", "v")
		if v, e := store.Flight("pending", "cmd", ttl, now); v.typ != 0 || e != nil {
			t.Fatal("expected a miss for pending")
		}

		rs := reqs("hit", "pending", "miss", "miss", "hit")
		resps := make([]FlightResponse, len(rs))
		store.Flights(now, rs, resps)

		for _, i := range []int{0, 4} {
			if resps[i].Value.string() != "v" || resps[i].Entry != nil {
				t.Fatalf("slot %d should be a hit, got %v %v", i, resps[i].Value, resps[i].Entry)
			}
		}
		if resps[1].Value.typ != 0 {
			t.Fatal("slot 1 should not be a hit")
		}
		if resps[2].Value.typ != 0 || resps[2].Entry != nil {
			t.Fatalf("slot 2 is the first occurrence of a miss and should be empty, got %v %v", resps[2].Value, resps[2].Entry)
		}
		if resps[3].Value.typ != 0 || resps[3].Entry == nil {
			t.Fatal("slot 3 is the second occurrence of a miss and should wait on the entry that slot 2 left")
		}
		if resps[1].Entry == nil {
			t.Fatal("slot 1 should wait on the pending entry")
		}

		// delivering the response of slot 2 reaches the waiter of slot 3, which is the placeholder Flights left
		m := strmsg('+', "mv")
		m.setExpireAt(now.Add(ttl).UnixMilli())
		store.Update("miss", "cmd", m)
		if v, err := resps[3].Entry.Wait(context.Background()); err != nil || v.string() != "mv" {
			t.Fatalf("unexpected response %v %v", v, err)
		}
		// and the placeholder is the one that Flight would have found
		if v, e := store.Flight("miss", "cmd", ttl, now); v.string() != "mv" || e != nil {
			t.Fatalf("expected a hit after Update, got %v %v", v, e)
		}
	})

	t.Run("Same As Flight", func(t *testing.T) {
		a, b := newSimpleAdapter(), newSimpleAdapter()
		for _, store := range []CacheStore{a, b} {
			fill(store, "hit", "v")
			store.Flight("pending", "cmd", ttl, now)
		}
		keys := []string{"miss", "hit", "pending", "miss", "other", "hit", "other"}
		rs := reqs(keys...)
		resps := make([]FlightResponse, len(rs))
		a.Flights(now, rs, resps)
		for i, r := range rs {
			v, e := b.Flight(r.Key, r.Cmd, r.TTL, now)
			if v.typ != resps[i].Value.typ || v.string() != resps[i].Value.string() || (e == nil) != (resps[i].Entry == nil) {
				t.Fatalf("slot %d (%s): Flights gave %v %v, Flight gave %v %v", i, r.Key, resps[i].Value, resps[i].Entry, v, e)
			}
		}
	})

	t.Run("Expired Value Is Not A Hit", func(t *testing.T) {
		store := newSimpleAdapter()
		fill(store, "k", "v")
		resps := make([]FlightResponse, 1)
		store.Flights(now.Add(2*ttl), reqs("k"), resps)
		if resps[0].Value.typ != 0 || resps[0].Entry != nil {
			t.Fatalf("expired value should be a miss, got %v %v", resps[0].Value, resps[0].Entry)
		}
	})

	t.Run("Entry Honors Ttl Of Its Request", func(t *testing.T) {
		store := newSimpleAdapter()
		rs := []FlightRequest{{Key: "k", Cmd: "cmd", TTL: 50 * time.Millisecond}}
		store.Flights(now, rs, make([]FlightResponse, 1))
		m := strmsg('+', "v")
		m.setExpireAt(now.Add(time.Hour).UnixMilli())
		if pxat := store.Update("k", "cmd", m); pxat != now.Add(50*time.Millisecond).UnixMilli() {
			t.Fatalf("expected the ttl of the request, got %d", pxat)
		}
	})

	t.Run("Empty Batch", func(t *testing.T) {
		newSimpleAdapter().Flights(now, nil, nil)
	})

	t.Run("Closed Store", func(t *testing.T) {
		store := newSimpleAdapter()
		store.Close(errors.New("closed"))
		resps := make([]FlightResponse, 2)
		store.Flights(now, reqs("a", "a"), resps)
		for i, r := range resps {
			if r.Value.typ != 0 || r.Entry != nil {
				t.Fatalf("slot %d: a closed store should report misses, got %v %v", i, r.Value, r.Entry)
			}
		}
	})

	t.Run("Concurrent Callers Share One Flight Per Key", func(t *testing.T) {
		const callers, nkeys = 16, 32
		store := newSimpleAdapter()
		keys := make([]string, nkeys)
		for i := range keys {
			keys[i] = "k" + strconv.Itoa(i)
		}
		var owners [nkeys]atomic.Int64
		var wg sync.WaitGroup
		for c := 0; c < callers; c++ {
			wg.Add(1)
			go func(c int) {
				defer wg.Done()
				rs := reqs(append(keys[c%nkeys:], keys[:c%nkeys]...)...) // each caller starts at another key
				rs = append(rs, rs[0])                                   // and repeats its first one
				resps := make([]FlightResponse, len(rs))
				store.Flights(now, rs, resps)
				for i, r := range resps {
					if r.Value.typ == 0 && r.Entry == nil {
						k, _ := strconv.Atoi(rs[i].Key[1:])
						owners[k].Add(1)
					}
				}
			}(c)
		}
		wg.Wait()
		for k := range owners {
			if n := owners[k].Load(); n != 1 {
				t.Fatalf("key %d should have exactly one owner that sends the request, got %d", k, n)
			}
		}
	})
}
