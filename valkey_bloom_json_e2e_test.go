package valkey

import (
	"bytes"
	"context"
	"errors"
	"math"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestValkeyBloomAndJSONCommandsIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	defer ShouldNotLeak(SetupLeakDetection())

	const addr = "127.0.0.1:6384"
	client, err := NewClient(ClientOption{
		InitAddress:       []string{addr},
		ConnWriteTimeout:  180 * time.Second,
		PipelineMultiplex: 1,
	})
	if err != nil {
		t.Fatalf("connect valkey-bundle at %s: %v", addr, err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	approxEqual := func(got, want, tol float64) bool {
		return math.Abs(got-want) <= tol
	}

	var keySeq atomic.Int64
	makeKey := func(t *testing.T, prefix string) string {
		t.Helper()
		seq := keySeq.Add(1)
		return prefix + ":" + strings.ReplaceAll(t.Name(), "/", ":") + ":" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":" + strconv.FormatInt(seq, 10)
	}
	cleanupDel := func(t *testing.T, keys ...string) {
		t.Helper()
		t.Cleanup(func() {
			cctx, ccancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer ccancel()
			for _, k := range keys {
				if err := client.Do(cctx, client.B().Del().Key(k).Build()).Error(); err != nil {
					t.Errorf("cleanup DEL %s: %v", k, err)
				}
			}
		})
	}
	waitCachedInt64 := func(t *testing.T, label string, makeCmd func() Cacheable, want int64) {
		t.Helper()
		pollCtx, cancelPoll := context.WithTimeout(ctx, 3*time.Second)
		defer cancelPoll()
		var lastGot int64
		var haveGot bool
		var pollErr error
		for {
			res := client.DoCache(pollCtx, makeCmd(), time.Minute)
			v, err := res.AsInt64()
			if err != nil {
				if errors.Is(err, context.DeadlineExceeded) {
					pollErr = err
					break
				}
				t.Fatalf("%s DoCache during invalidation poll: %v", label, err)
			}
			lastGot, haveGot = v, true
			if v == want {
				if res.IsCacheHit() {
					t.Fatalf("%s returned %d via cache hit before observing invalidation miss", label, want)
				}
				return
			}
			if !res.IsCacheHit() {
				t.Fatalf("%s cache miss returned %d, want %d", label, v, want)
			}
			timer := time.NewTimer(20 * time.Millisecond)
			select {
			case <-pollCtx.Done():
				timer.Stop()
				t.Fatalf("%s was not invalidated: last=%d, want %d", label, lastGot, want)
			case <-timer.C:
			}
		}
		if haveGot {
			t.Fatalf("%s was not invalidated: last=%d (err=%v), want %d", label, lastGot, pollErr, want)
		}
		t.Fatalf("%s was not invalidated: err=%v, want %d", label, pollErr, want)
	}

	t.Run("valkey-bloom", func(t *testing.T) {
		k := makeKey(t, "bf")
		kMissing := makeKey(t, "bf-missing")
		kMissingCard := makeKey(t, "bf-missingcard")
		kBadSeed := makeKey(t, "bf-badseed")
		kBadCombo := makeKey(t, "bf-badcombo")
		kBadScale := makeKey(t, "bf-badscale")
		kNonScale := makeKey(t, "bf-nonscale")
		kSeedSame := makeKey(t, "bf-seedsame")
		kSeedDiff := makeKey(t, "bf-seeddiff")
		cleanupDel(t, k, kMissing, kMissingCard, kBadSeed, kBadCombo, kBadScale, kNonScale, kSeedSame, kSeedDiff)

		writer, err := NewClient(ClientOption{
			InitAddress:       []string{addr},
			DisableCache:      true,
			PipelineMultiplex: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(writer.Close)

		// BF.CARD on missing key returns 0, caches 0, and invalidates once created by another client.
		missingFirst := client.DoCache(ctx, client.B().BfCard().Key(kMissingCard).Cache(), time.Minute)
		if n, err := missingFirst.AsInt64(); missingFirst.IsCacheHit() || err != nil || n != 0 {
			t.Fatalf("BF.CARD missing initial DoCache = (hit=%v val=%d err=%v), want (false, 0, nil)", missingFirst.IsCacheHit(), n, err)
		}
		missingHit := client.DoCache(ctx, client.B().BfCard().Key(kMissingCard).Cache(), time.Minute)
		if n, err := missingHit.AsInt64(); !missingHit.IsCacheHit() || err != nil || n != 0 {
			t.Fatalf("BF.CARD missing cached DoCache = (hit=%v val=%d err=%v), want (true, 0, nil)", missingHit.IsCacheHit(), n, err)
		}
		if ok, err := writer.Do(ctx, writer.B().BfAdd().Key(kMissingCard).Item("first").Build()).AsBool(); err != nil || !ok {
			t.Fatalf("BF.ADD on missing key = %v, %v; want true, nil", ok, err)
		}
		waitCachedInt64(t, "BF.CARD on newly created key", func() Cacheable {
			return client.B().BfCard().Key(kMissingCard).Cache()
		}, 1)
		if postMissing := client.DoCache(ctx, client.B().BfCard().Key(kMissingCard).Cache(), time.Minute); !postMissing.IsCacheHit() {
			t.Fatalf("post-create cached BF.CARD expected cache hit")
		} else if n, err := postMissing.AsInt64(); err != nil || n != 1 {
			t.Fatalf("post-create cached BF.CARD = %d, %v; want 1, nil", n, err)
		}

		// NOCREATE on missing key must return a Valkey error without creating the key.
		if err := client.Do(ctx, client.B().BfInsert().Key(kMissing).Nocreate().Items().Item("x").Build()).Error(); err == nil {
			t.Fatalf("BF.INSERT NOCREATE on missing key expected error, got nil")
		} else if verr, ok := IsValkeyErr(err); !ok || !strings.Contains(strings.ToLower(verr.Error()), "not found") {
			t.Fatalf("BF.INSERT NOCREATE expected not-found ValkeyError, got %T: %v", err, err)
		}
		if ex, err := client.Do(ctx, client.B().Exists().Key(kMissing).Build()).AsInt64(); err != nil || ex != 0 {
			t.Fatalf("EXISTS after BF.INSERT NOCREATE missing = %d, %v; want 0", ex, err)
		}

		// Invalid non-32-byte SEED must be rejected without creating the key.
		if err := client.Do(ctx, client.B().BfInsert().Key(kBadSeed).Capacity(10).Error(0.01).Seed("short").Build()).Error(); err == nil {
			t.Fatalf("BF.INSERT short SEED expected error, got nil")
		} else if verr, ok := IsValkeyErr(err); !ok || !strings.Contains(strings.ToLower(verr.Error()), "invalid seed") {
			t.Fatalf("BF.INSERT short SEED expected invalid-seed ValkeyError, got %T: %v", err, err)
		}
		if ex, err := client.Do(ctx, client.B().Exists().Key(kBadSeed).Build()).AsInt64(); err != nil || ex != 0 {
			t.Fatalf("EXISTS after invalid SEED = %d, %v; want 0", ex, err)
		}

		// NONSCALING combined with VALIDATESCALETO must be rejected without creating the key.
		if err := client.Do(ctx, client.B().BfInsert().Key(kBadCombo).Capacity(10).Error(0.01).Validatescaleto(100).Nonscaling().Build()).Error(); err == nil {
			t.Fatalf("BF.INSERT NONSCALING+VALIDATESCALETO expected error, got nil")
		} else if verr, ok := IsValkeyErr(err); !ok || !strings.Contains(strings.ToLower(verr.Error()), "nonscaling") || !strings.Contains(strings.ToLower(verr.Error()), "validatescaleto") {
			t.Fatalf("BF.INSERT NONSCALING+VALIDATESCALETO expected ValkeyError, got %T: %v", err, err)
		}
		if ex, err := client.Do(ctx, client.B().Exists().Key(kBadCombo).Build()).AsInt64(); err != nil || ex != 0 {
			t.Fatalf("EXISTS after NONSCALING+VALIDATESCALETO = %d, %v; want 0", ex, err)
		}

		// Excessive VALIDATESCALETO must be rejected server-side without creating the key.
		if err := client.Do(ctx, client.B().BfInsert().Key(kBadScale).Capacity(10).Error(0.01).Expansion(2).Tightening(0.1).Validatescaleto(999999999999).Build()).Error(); err == nil {
			t.Fatalf("BF.INSERT excessive VALIDATESCALETO expected error, got nil")
		} else if verr, ok := IsValkeyErr(err); !ok || !strings.Contains(strings.ToLower(verr.Error()), "validatescaleto") {
			t.Fatalf("BF.INSERT excessive VALIDATESCALETO expected ValkeyError, got %T: %v", err, err)
		}
		if ex, err := client.Do(ctx, client.B().Exists().Key(kBadScale).Build()).AsInt64(); err != nil || ex != 0 {
			t.Fatalf("EXISTS after excessive VALIDATESCALETO = %d, %v; want 0", ex, err)
		}

		// NONSCALING filter reports ERROR, Nil for EXPANSION, error for TIGHTENING/MAXSCALEDCAPACITY, and rejects overflow.
		nonScaleSeed := strings.Repeat("n", 32)
		nsAdded, err := client.Do(ctx, client.B().BfInsert().Key(kNonScale).Capacity(1).Error(0.0001).Seed(nonScaleSeed).Nonscaling().Items().Item("only").Build()).AsBoolSlice()
		if err != nil || len(nsAdded) != 1 || !nsAdded[0] {
			t.Fatalf("BF.INSERT NONSCALING = %v, %v; want [true], nil", nsAdded, err)
		}
		if nsErrRate, err := client.Do(ctx, client.B().BfInfo().Key(kNonScale).Error().Build()).AsFloat64(); err != nil || !approxEqual(nsErrRate, 0.0001, 1e-8) {
			t.Fatalf("BF.INFO ERROR on NONSCALING filter = %v, %v; want 0.0001", nsErrRate, err)
		}
		if _, err := client.Do(ctx, client.B().BfInfo().Key(kNonScale).Expansion().Build()).AsInt64(); !IsValkeyNil(err) {
			t.Fatalf("BF.INFO EXPANSION on NONSCALING filter: want Nil, got %v", err)
		}
		if err := client.Do(ctx, client.B().BfInfo().Key(kNonScale).Tightening().Build()).Error(); err == nil {
			t.Fatalf("BF.INFO TIGHTENING on NONSCALING filter expected error, got nil")
		} else if _, ok := IsValkeyErr(err); !ok {
			t.Fatalf("BF.INFO TIGHTENING on NONSCALING filter expected ValkeyError, got %T: %v", err, err)
		}
		if err := client.Do(ctx, client.B().BfInfo().Key(kNonScale).Maxscaledcapacity().Build()).Error(); err == nil {
			t.Fatalf("BF.INFO MAXSCALEDCAPACITY on NONSCALING filter expected error, got nil")
		} else if _, ok := IsValkeyErr(err); !ok {
			t.Fatalf("BF.INFO MAXSCALEDCAPACITY on NONSCALING filter expected ValkeyError, got %T: %v", err, err)
		}
		if err := client.Do(ctx, client.B().BfAdd().Key(kNonScale).Item("overflow").Build()).Error(); err == nil {
			t.Fatalf("BF.ADD past NONSCALING capacity expected error, got nil")
		} else if verr, ok := IsValkeyErr(err); !ok || !strings.Contains(strings.ToLower(verr.Error()), "non scaling") {
			t.Fatalf("BF.ADD past NONSCALING capacity expected non-scaling ValkeyError, got %T: %v", err, err)
		}

		seedA := strings.Repeat("a", 32)
		seedB := strings.Repeat("b", 32)

		// BF.INSERT without ITEMS creates the scalable filter using non-default ERROR/TIGHTENING and returns [].
		res, err := client.Do(ctx, client.B().BfInsert().Key(k).
			Capacity(100).Error(0.005).Expansion(2).Seed(seedA).Tightening(0.25).Validatescaleto(1000).
			Build()).AsBoolSlice()
		if err != nil || len(res) != 0 {
			t.Fatalf("BF.INSERT without ITEMS = %v, %v; want [], nil", res, err)
		}
		if card, err := client.Do(ctx, client.B().BfCard().Key(k).Build()).AsInt64(); err != nil || card != 0 {
			t.Fatalf("BF.CARD on empty created filter = %d, %v; want 0", card, err)
		}

		// Insert items via BF.INSERT with ITEMS.
		added, err := client.Do(ctx, client.B().BfInsert().Key(k).Nocreate().Items().Item("alpha", "beta").Build()).AsBoolSlice()
		if err != nil || len(added) != 2 || !added[0] || !added[1] {
			t.Fatalf("BF.INSERT ITEMS = %v, %v; want [true true], nil", added, err)
		}

		// Determinism check: identical 32-byte SEED produces identical RDB bitmap; different SEED produces a different bitmap.
		if sameRes, err := client.Do(ctx, client.B().BfInsert().Key(kSeedSame).
			Capacity(100).Error(0.005).Expansion(2).Seed(seedA).Tightening(0.25).Validatescaleto(1000).
			Items().Item("alpha", "beta").Build()).AsBoolSlice(); err != nil || len(sameRes) != 2 || !sameRes[0] || !sameRes[1] {
			t.Fatalf("BF.INSERT kSeedSame = %v, %v; want [true true]", sameRes, err)
		}
		if diffRes, err := client.Do(ctx, client.B().BfInsert().Key(kSeedDiff).
			Capacity(100).Error(0.005).Expansion(2).Seed(seedB).Tightening(0.25).Validatescaleto(1000).
			Items().Item("alpha", "beta").Build()).AsBoolSlice(); err != nil || len(diffRes) != 2 || !diffRes[0] || !diffRes[1] {
			t.Fatalf("BF.INSERT kSeedDiff = %v, %v; want [true true]", diffRes, err)
		}
		dumpK, err := client.Do(ctx, client.B().Dump().Key(k).Build()).AsBytes()
		if err != nil || len(dumpK) == 0 {
			t.Fatalf("DUMP k = len(%d), %v", len(dumpK), err)
		}
		dumpSame, err := client.Do(ctx, client.B().Dump().Key(kSeedSame).Build()).AsBytes()
		if err != nil || !bytes.Equal(dumpK, dumpSame) {
			t.Fatalf("DUMP k vs kSeedSame (identical 32-byte SEED) did not match (err=%v)", err)
		}
		dumpDiff, err := client.Do(ctx, client.B().Dump().Key(kSeedDiff).Build()).AsBytes()
		if err != nil || bytes.Equal(dumpK, dumpDiff) {
			t.Fatalf("DUMP k vs kSeedDiff (distinct 32-byte SEED) unexpectedly matched (err=%v)", err)
		}

		// BF.INFO ERROR, TIGHTENING, MAXSCALEDCAPACITY, and ITEMS (non-default 0.005 / 0.25 prove options took effect).
		errRate, err := client.Do(ctx, client.B().BfInfo().Key(k).Error().Build()).AsFloat64()
		if err != nil || !approxEqual(errRate, 0.005, 1e-6) {
			t.Fatalf("BF.INFO ERROR = %v, %v; want ~0.005", errRate, err)
		}
		tightening, err := client.Do(ctx, client.B().BfInfo().Key(k).Tightening().Build()).AsFloat64()
		if err != nil || !approxEqual(tightening, 0.25, 1e-9) {
			t.Fatalf("BF.INFO TIGHTENING = %v, %v; want 0.25", tightening, err)
		}
		maxCap, err := client.Do(ctx, client.B().BfInfo().Key(k).Maxscaledcapacity().Build()).AsInt64()
		if err != nil || maxCap < 1000 {
			t.Fatalf("BF.INFO MAXSCALEDCAPACITY = %v, %v; want >= 1000", maxCap, err)
		}
		items, err := client.Do(ctx, client.B().BfInfo().Key(k).Items().Build()).AsInt64()
		if err != nil || items != 2 {
			t.Fatalf("BF.INFO ITEMS = %v, %v; want 2", items, err)
		}

		// Verify BF.INFO new sub-options populate and hit the client-side cache without cache-key collision.
		assertCachedFloat := func(label string, makeCmd func() Cacheable, want, tol float64) {
			t.Helper()
			if r := client.DoCache(ctx, makeCmd(), time.Minute); r.IsCacheHit() {
				t.Fatalf("%s initial DoCache unexpectedly hit", label)
			} else if v, err := r.AsFloat64(); err != nil || !approxEqual(v, want, tol) {
				t.Fatalf("%s initial DoCache = %v, %v; want %v", label, v, err, want)
			}
			if r := client.DoCache(ctx, makeCmd(), time.Minute); !r.IsCacheHit() {
				t.Fatalf("%s second DoCache expected cache hit", label)
			} else if v, err := r.AsFloat64(); err != nil || !approxEqual(v, want, tol) {
				t.Fatalf("%s cached DoCache = %v, %v; want %v", label, v, err, want)
			}
		}
		assertCachedInt := func(label string, makeCmd func() Cacheable, want int64) {
			t.Helper()
			if r := client.DoCache(ctx, makeCmd(), time.Minute); r.IsCacheHit() {
				t.Fatalf("%s initial DoCache unexpectedly hit", label)
			} else if v, err := r.AsInt64(); err != nil || v != want {
				t.Fatalf("%s initial DoCache = %v, %v; want %d", label, v, err, want)
			}
			if r := client.DoCache(ctx, makeCmd(), time.Minute); !r.IsCacheHit() {
				t.Fatalf("%s second DoCache expected cache hit", label)
			} else if v, err := r.AsInt64(); err != nil || v != want {
				t.Fatalf("%s cached DoCache = %v, %v; want %d", label, v, err, want)
			}
		}
		assertCachedFloat("BF.INFO ERROR", func() Cacheable { return client.B().BfInfo().Key(k).Error().Cache() }, 0.005, 1e-6)
		assertCachedFloat("BF.INFO TIGHTENING", func() Cacheable { return client.B().BfInfo().Key(k).Tightening().Cache() }, 0.25, 1e-9)
		assertCachedInt("BF.INFO MAXSCALEDCAPACITY", func() Cacheable { return client.B().BfInfo().Key(k).Maxscaledcapacity().Cache() }, maxCap)
		assertCachedInt("BF.INFO ITEMS", func() Cacheable { return client.B().BfInfo().Key(k).Items().Cache() }, 2)

		// BF.CARD read-only, uncached Do, and client-side caching + cross-client invalidation.
		cardCmd := client.B().BfCard().Key(k).Build()
		if !cardCmd.IsReadOnly() || !cardCmd.IsRetryable() || cardCmd.IsWrite() {
			t.Fatalf("BF.CARD flags unexpected: readonly=%v retryable=%v write=%v", cardCmd.IsReadOnly(), cardCmd.IsRetryable(), cardCmd.IsWrite())
		}
		if card, err := client.Do(ctx, cardCmd).AsInt64(); err != nil || card != 2 {
			t.Fatalf("BF.CARD uncached Do = %d, %v; want 2", card, err)
		}
		assertCachedInt("BF.CARD", func() Cacheable { return client.B().BfCard().Key(k).Cache() }, 2)

		if ok, err := writer.Do(ctx, writer.B().BfAdd().Key(k).Item("gamma").Build()).AsBool(); err != nil || !ok {
			t.Fatalf("BF.ADD gamma = %v, %v; want true, nil", ok, err)
		}
		waitCachedInt64(t, "BF.CARD", func() Cacheable {
			return client.B().BfCard().Key(k).Cache()
		}, 3)
		waitCachedInt64(t, "BF.INFO ITEMS", func() Cacheable {
			return client.B().BfInfo().Key(k).Items().Cache()
		}, 3)
		if postCard := client.DoCache(ctx, client.B().BfCard().Key(k).Cache(), time.Minute); !postCard.IsCacheHit() {
			t.Fatalf("post-BF.ADD cached BF.CARD expected cache hit")
		} else if cn, cerr := postCard.AsInt64(); cerr != nil || cn != 3 {
			t.Fatalf("post-BF.ADD cached BF.CARD = %d, %v; want 3, nil", cn, cerr)
		}
		if postItems := client.DoCache(ctx, client.B().BfInfo().Key(k).Items().Cache(), time.Minute); !postItems.IsCacheHit() {
			t.Fatalf("post-BF.ADD cached BF.INFO ITEMS expected cache hit")
		} else if cn, cerr := postItems.AsInt64(); cerr != nil || cn != 3 {
			t.Fatalf("post-BF.ADD cached BF.INFO ITEMS = %d, %v; want 3, nil", cn, cerr)
		}
		if card, err := client.Do(ctx, client.B().BfCard().Key(k).Build()).AsInt64(); err != nil || card != 3 {
			t.Fatalf("BF.CARD uncached Do after BF.ADD = %d, %v; want 3", card, err)
		}

		// Duplicate item via BF.INSERT returns [false] and leaves cardinality and ITEMS count unchanged.
		dupRes, err := client.Do(ctx, client.B().BfInsert().Key(k).Nocreate().Items().Item("alpha").Build()).AsBoolSlice()
		if err != nil || len(dupRes) != 1 || dupRes[0] {
			t.Fatalf("BF.INSERT duplicate alpha = %v, %v; want [false], nil", dupRes, err)
		}
		if card, err := client.Do(ctx, client.B().BfCard().Key(k).Build()).AsInt64(); err != nil || card != 3 {
			t.Fatalf("BF.CARD after duplicate insert = %d, %v; want 3", card, err)
		}
		if items, err := client.Do(ctx, client.B().BfInfo().Key(k).Items().Build()).AsInt64(); err != nil || items != 3 {
			t.Fatalf("BF.INFO ITEMS after duplicate insert = %d, %v; want 3", items, err)
		}
	})

	t.Run("valkey-json", func(t *testing.T) {
		k := makeKey(t, "json")
		kScalar := makeKey(t, "json-scalar")
		kMissing := makeKey(t, "json-missing")
		cleanupDel(t, k, kScalar, kMissing)

		// Missing key returns Nil for both DEPTH and FIELDS (with and without path).
		if _, err := client.Do(ctx, client.B().JsonDebugDepth().Key(kMissing).Build()).AsInt64(); !IsValkeyNil(err) {
			t.Fatalf("JSON.DEBUG DEPTH on missing key: want Nil, got %v", err)
		}
		if _, err := client.Do(ctx, client.B().JsonDebugFields().Key(kMissing).Build()).AsInt64(); !IsValkeyNil(err) {
			t.Fatalf("JSON.DEBUG FIELDS on missing key: want Nil, got %v", err)
		}
		if _, err := client.Do(ctx, client.B().JsonDebugFields().Key(kMissing).Path("$.a").Build()).AsIntSlice(); !IsValkeyNil(err) {
			t.Fatalf("JSON.DEBUG FIELDS path on missing key: want Nil, got %v", err)
		}

		// Scalar root document: depth = 0, fields = 1.
		if err := client.Do(ctx, client.B().JsonSet().Key(kScalar).Path("$").Value(`42`).Build()).Error(); err != nil {
			t.Fatalf("JSON.SET scalar: %v", err)
		}
		if depth, err := client.Do(ctx, client.B().JsonDebugDepth().Key(kScalar).Build()).AsInt64(); err != nil || depth != 0 {
			t.Fatalf("JSON.DEBUG DEPTH scalar = %d, %v; want 0", depth, err)
		}
		if fields, err := client.Do(ctx, client.B().JsonDebugFields().Key(kScalar).Build()).AsInt64(); err != nil || fields != 1 {
			t.Fatalf("JSON.DEBUG FIELDS scalar = %d, %v; want 1", fields, err)
		}

		// Nested objects and arrays:
		// Root (0) -> a (1) -> b, c (2); d (1) -> 10 (2), [20,30] (2) -> 20, 30 (3).
		// Max depth = 3; root fields = 8; $.a = [2]; $.a.* = [1, 1]; $.missing = []; legacy .a = 2.
		if err := client.Do(ctx, client.B().JsonSet().Key(k).Path("$").Value(`{"a":{"b":1,"c":2},"d":[10,[20,30]]}`).Build()).Error(); err != nil {
			t.Fatalf("JSON.SET nested: %v", err)
		}

		depthCmd := client.B().JsonDebugDepth().Key(k).Build()
		if !depthCmd.IsReadOnly() || !depthCmd.IsRetryable() || depthCmd.IsWrite() {
			t.Fatalf("JSON.DEBUG DEPTH flags unexpected: readonly=%v retryable=%v write=%v", depthCmd.IsReadOnly(), depthCmd.IsRetryable(), depthCmd.IsWrite())
		}
		if depth, err := client.Do(ctx, depthCmd).AsInt64(); err != nil || depth != 3 {
			t.Fatalf("JSON.DEBUG DEPTH = %d, %v; want 3", depth, err)
		}

		fieldsCmd := client.B().JsonDebugFields().Key(k).Build()
		if !fieldsCmd.IsReadOnly() || !fieldsCmd.IsRetryable() || fieldsCmd.IsWrite() {
			t.Fatalf("JSON.DEBUG FIELDS flags unexpected: readonly=%v retryable=%v write=%v", fieldsCmd.IsReadOnly(), fieldsCmd.IsRetryable(), fieldsCmd.IsWrite())
		}
		if fields, err := client.Do(ctx, fieldsCmd).AsInt64(); err != nil || fields != 8 {
			t.Fatalf("JSON.DEBUG FIELDS (root) = %d, %v; want 8", fields, err)
		}

		if subFields, err := client.Do(ctx, client.B().JsonDebugFields().Key(k).Path("$.a").Build()).AsIntSlice(); err != nil || len(subFields) != 1 || subFields[0] != 2 {
			t.Fatalf("JSON.DEBUG FIELDS $.a = %v, %v; want [2]", subFields, err)
		}
		if multiFields, err := client.Do(ctx, client.B().JsonDebugFields().Key(k).Path("$.a.*").Build()).AsIntSlice(); err != nil || len(multiFields) != 2 || multiFields[0] != 1 || multiFields[1] != 1 {
			t.Fatalf("JSON.DEBUG FIELDS $.a.* = %v, %v; want [1 1]", multiFields, err)
		}
		if emptyFields, err := client.Do(ctx, client.B().JsonDebugFields().Key(k).Path("$.missing").Build()).AsIntSlice(); err != nil || len(emptyFields) != 0 {
			t.Fatalf("JSON.DEBUG FIELDS $.missing = %v, %v; want []", emptyFields, err)
		}
		if legacyFields, err := client.Do(ctx, client.B().JsonDebugFields().Key(k).Path(".a").Build()).AsInt64(); err != nil || legacyFields != 2 {
			t.Fatalf("JSON.DEBUG FIELDS .a (legacy) = %d, %v; want 2", legacyFields, err)
		}
	})
}
