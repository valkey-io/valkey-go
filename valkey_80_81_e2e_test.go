package valkey

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func parseValkey8081Version(raw string) ([3]int, error) {
	var out [3]int
	core, _, _ := strings.Cut(strings.TrimSpace(raw), "-")
	core, _, _ = strings.Cut(core, "+")
	parts := strings.Split(core, ".")
	if len(parts) < 2 {
		return out, fmt.Errorf("unexpected valkey_version %q", raw)
	}
	for i, p := range parts {
		n, err := strconv.Atoi(p)
		if err != nil || n < 0 {
			return out, fmt.Errorf("parse valkey_version %q: invalid component %q", raw, p)
		}
		if i < len(out) {
			out[i] = n
		}
	}
	return out, nil
}

func versionAtLeast(got, minVer [3]int) bool {
	for i := range 3 {
		if got[i] != minVer[i] {
			return got[i] > minVer[i]
		}
	}
	return true
}

func detectValkey8081Version(t *testing.T, ctx context.Context, client Client, addr string) ([3]int, string) {
	t.Helper()
	info, err := client.Do(ctx, client.B().Info().Section("server").Build()).ToString()
	if err != nil {
		t.Fatalf("INFO server on %s: %v", addr, err)
	}
	rawVer := ""
	for line := range strings.SplitSeq(info, "\n") {
		line = strings.TrimSpace(line)
		if v, ok := strings.CutPrefix(line, "valkey_version:"); ok {
			rawVer = strings.TrimSpace(v)
			break
		}
	}
	if rawVer == "" {
		t.Fatalf("INFO server on %s missing valkey_version", addr)
	}
	ver, err := parseValkey8081Version(rawVer)
	if err != nil {
		t.Fatal(err)
	}
	return ver, rawVer
}

func TestValkey80And81CommandsIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	defer ShouldNotLeak(SetupLeakDetection())

	t.Run("sentinel-8.0", func(t *testing.T) {
		const sentinelAddr = "127.0.0.1:26379"
		client, err := NewClient(ClientOption{
			InitAddress:       []string{sentinelAddr},
			ForceSingleClient: true,
			DisableCache:      true,
			PipelineMultiplex: 1,
		})
		if err != nil {
			t.Fatalf("connect sentinel at %s: %v", sentinelAddr, err)
		}
		t.Cleanup(client.Close)

		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		t.Cleanup(cancel)

		ver, rawVer := detectValkey8081Version(t, ctx, client, sentinelAddr)
		if !versionAtLeast(ver, [3]int{8, 0, 0}) {
			t.Skipf("requires Valkey >= 8.0.0 (got %s)", rawVer)
		}

		addr, err := client.Do(ctx, client.B().SentinelGetPrimaryAddrByName().Primary("test").Build()).AsStrSlice()
		if err != nil || len(addr) != 2 || addr[0] == "" || addr[1] != "6380" {
			t.Fatalf("SENTINEL GET-PRIMARY-ADDR-BY-NAME test = %v, %v; want [host, 6380]", addr, err)
		}
		primary, err := client.Do(ctx, client.B().SentinelPrimary().Primary("test").Build()).AsStrMap()
		if err != nil || primary["name"] != "test" || primary["port"] != "6380" {
			t.Fatalf("SENTINEL PRIMARY test = %v, %v; want name=test port=6380", primary, err)
		}
		primaries, err := client.Do(ctx, client.B().SentinelPrimaries().Build()).ToArray()
		if err != nil || len(primaries) != 1 {
			t.Fatalf("SENTINEL PRIMARIES = len(%d), %v; want 1", len(primaries), err)
		}
		pm, err := primaries[0].AsStrMap()
		if err != nil || pm["name"] != "test" || pm["port"] != "6380" {
			t.Fatalf("SENTINEL PRIMARIES[0] = %v, %v; want name=test port=6380", pm, err)
		}
	})

	for _, target := range []struct {
		name string
		addr string
	}{
		{name: "valkey-8.0", addr: "127.0.0.1:6379"},
		{name: "valkey-9.2", addr: "127.0.0.1:6383"},
	} {
		t.Run(target.name, func(t *testing.T) {
			runValkey80And81ServerTests(t, target.addr)
		})
	}
}

func runValkey80And81ServerTests(t *testing.T, addr string) {
	t.Helper()
	client, err := NewClient(ClientOption{
		InitAddress:       []string{addr},
		ForceSingleClient: true,
		PipelineMultiplex: 1,
	})
	if err != nil {
		t.Fatalf("connect %s: %v", addr, err)
	}
	t.Cleanup(client.Close)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)

	ver, rawVer := detectValkey8081Version(t, ctx, client, addr)
	require := func(t *testing.T, maj, min, patch int) {
		t.Helper()
		if !versionAtLeast(ver, [3]int{maj, min, patch}) {
			t.Skipf("requires Valkey >= %d.%d.%d (got %s)", maj, min, patch, rawVer)
		}
	}

	var seq atomic.Int64
	makeKey := func(t *testing.T, prefix string) string {
		t.Helper()
		return prefix + ":" + strings.ReplaceAll(t.Name(), "/", ":") + ":" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":" + strconv.FormatInt(seq.Add(1), 10)
	}

	t.Run("8.0 BITCOUNT start without end", func(t *testing.T) {
		require(t, 8, 0, 0)
		k := makeKey(t, "bitcount")
		t.Cleanup(func() {
			cctx, ccancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer ccancel()
			if err := client.Do(cctx, client.B().Del().Key(k).Build()).Error(); err != nil {
				t.Errorf("cleanup DEL %s: %v", k, err)
			}
		})
		if err := client.Do(ctx, client.B().Set().Key(k).Value("foobar").Build()).Error(); err != nil {
			t.Fatalf("SET %s: %v", k, err)
		}
		// "oobar" has 22 set bits.
		if got, err := client.Do(ctx, client.B().Bitcount().Key(k).Start(1).Build()).AsInt64(); err != nil || got != 22 {
			t.Fatalf("BITCOUNT %s 1 = %d, %v; want 22", k, got, err)
		}
		// Verify client-side caching works for the start-only form without colliding with start+end.
		if r := client.DoCache(ctx, client.B().Bitcount().Key(k).Start(1).Cache(), time.Minute); r.IsCacheHit() {
			t.Fatalf("BITCOUNT start-only initial DoCache unexpectedly hit")
		} else if got, err := r.AsInt64(); err != nil || got != 22 {
			t.Fatalf("BITCOUNT start-only initial DoCache = %d, %v; want 22", got, err)
		}
		if r := client.DoCache(ctx, client.B().Bitcount().Key(k).Start(1).Cache(), time.Minute); !r.IsCacheHit() {
			t.Fatalf("BITCOUNT start-only second DoCache expected cache hit")
		} else if got, err := r.AsInt64(); err != nil || got != 22 {
			t.Fatalf("BITCOUNT start-only cached DoCache = %d, %v; want 22", got, err)
		}
		if r := client.DoCache(ctx, client.B().Bitcount().Key(k).Start(1).End(2).Cache(), time.Minute); r.IsCacheHit() {
			t.Fatalf("BITCOUNT start+end initial DoCache unexpectedly collided with start-only")
		} else if got, err := r.AsInt64(); err != nil || got != 12 {
			t.Fatalf("BITCOUNT start+end = %d, %v; want 12", got, err)
		}
	})

	t.Run("8.0 CLIENT LIST TYPE primary", func(t *testing.T) {
		require(t, 8, 0, 0)
		// Standalone servers have no primary-role client connections, so TYPE primary must succeed with empty output.
		out, err := client.Do(ctx, client.B().ClientList().TypePrimary().Build()).ToString()
		if err != nil {
			t.Fatalf("CLIENT LIST TYPE PRIMARY: %v", err)
		}
		// valkey-go keeps the RESP3 verbatim string format prefix (e.g. "txt:").
		if strings.TrimSpace(strings.TrimPrefix(out, "txt:")) != "" {
			t.Fatalf("CLIENT LIST TYPE PRIMARY on standalone = %q, want empty", out)
		}
	})

	t.Run("9.0 CLIENT LIST NOT-TYPE primary", func(t *testing.T) {
		require(t, 9, 0, 0)
		id, err := client.Do(ctx, client.B().ClientId().Build()).AsInt64()
		if err != nil {
			t.Fatalf("CLIENT ID: %v", err)
		}
		out, err := client.Do(ctx, client.B().ClientList().NotTypePrimary().Build()).ToString()
		if err != nil {
			t.Fatalf("CLIENT LIST NOT-TYPE PRIMARY: %v", err)
		}
		want := fmt.Sprintf("id=%d ", id)
		if !strings.Contains(out, want) {
			t.Fatalf("CLIENT LIST NOT-TYPE PRIMARY missing %q in %q", want, out)
		}
	})

	t.Run("8.1 BGSAVE CANCEL", func(t *testing.T) {
		require(t, 8, 1, 0)
		// Wait briefly for any prior background save on a reused local fixture.
		deadline := time.Now().Add(5 * time.Second)
		for {
			pers, err := client.Do(ctx, client.B().Info().Section("persistence").Build()).ToString()
			if err != nil {
				t.Fatalf("INFO persistence: %v", err)
			}
			if !strings.Contains(pers, "rdb_bgsave_in_progress:1") {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("background save still in progress before BGSAVE CANCEL test")
			}
			time.Sleep(50 * time.Millisecond)
		}
		err := client.Do(ctx, client.B().Bgsave().Cancel().Build()).Error()
		if err == nil {
			t.Fatalf("idle BGSAVE CANCEL expected ValkeyError, got nil")
		} else if verr, ok := IsValkeyErr(err); !ok || !strings.Contains(strings.ToLower(verr.Error()), "not in progress") {
			t.Fatalf("idle BGSAVE CANCEL expected ValkeyError containing %q, got %T: %v", "not in progress", err, err)
		}
	})

	t.Run("8.1 CLIENT KILL ID multiple IDs", func(t *testing.T) {
		require(t, 8, 1, 0)
		newVictim := func() (Client, int64) {
			c, err := NewClient(ClientOption{
				InitAddress:       []string{addr},
				ForceSingleClient: true,
				DisableCache:      true,
				PipelineMultiplex: 1,
			})
			if err != nil {
				t.Fatalf("connect victim client: %v", err)
			}
			t.Cleanup(c.Close)
			id, err := c.Do(ctx, c.B().ClientId().Build()).AsInt64()
			if err != nil {
				t.Fatalf("victim CLIENT ID: %v", err)
			}
			return c, id
		}
		_, id1 := newVictim()
		_, id2 := newVictim()
		_, id3 := newVictim()

		killed, err := client.Do(ctx, client.B().ClientKill().Id(id1).ClientId(id2, id3).Build()).AsInt64()
		if err != nil || killed != 3 {
			t.Fatalf("CLIENT KILL ID %d %d %d = %d, %v; want 3", id1, id2, id3, killed, err)
		}
	})

	t.Run("8.1 CLIENT IMPORT-SOURCE", func(t *testing.T) {
		require(t, 8, 1, 0)
		cfg, err := client.Do(ctx, client.B().ConfigGet().Parameter("import-mode").Build()).AsStrMap()
		if err != nil {
			t.Fatalf("CONFIG GET import-mode: %v", err)
		}
		prev, ok := cfg["import-mode"]
		if !ok {
			t.Fatalf("CONFIG GET import-mode missing key in %v", cfg)
		}
		t.Cleanup(func() {
			cctx, ccancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer ccancel()
			if err := client.Do(cctx, client.B().ConfigSet().ParameterValue().ParameterValue("import-mode", prev).Build()).Error(); err != nil {
				t.Errorf("restore import-mode=%s: %v", prev, err)
			}
		})
		if err := client.Do(ctx, client.B().ConfigSet().ParameterValue().ParameterValue("import-mode", "no").Build()).Error(); err != nil {
			t.Fatalf("CONFIG SET import-mode no: %v", err)
		}

		// Rejected when import-mode is disabled.
		if err := client.Do(ctx, client.B().ClientImportSource().On().Build()).Error(); err == nil {
			t.Fatalf("CLIENT IMPORT-SOURCE ON with import-mode=no expected error, got nil")
		} else if verr, ok := IsValkeyErr(err); !ok || !strings.Contains(strings.ToLower(verr.Error()), "import mode") {
			t.Fatalf("CLIENT IMPORT-SOURCE ON expected ValkeyError containing %q, got %T: %v", "import mode", err, err)
		}

		// Succeeds on a dedicated connection when import-mode is enabled, then resets cleanly.
		if err := client.Do(ctx, client.B().ConfigSet().ParameterValue().ParameterValue("import-mode", "yes").Build()).Error(); err != nil {
			t.Fatalf("CONFIG SET import-mode yes: %v", err)
		}
		if err := client.Dedicated(func(dc DedicatedClient) error {
			enabled := false
			defer func() {
				if !enabled {
					return
				}
				cctx, ccancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer ccancel()
				if err := dc.Do(cctx, dc.B().ClientImportSource().Off().Build()).Error(); err != nil {
					t.Errorf("cleanup CLIENT IMPORT-SOURCE OFF: %v", err)
				}
			}()
			if err := dc.Do(ctx, dc.B().ClientImportSource().On().Build()).Error(); err != nil {
				return fmt.Errorf("CLIENT IMPORT-SOURCE ON: %w", err)
			}
			enabled = true
			if err := dc.Do(ctx, dc.B().ClientImportSource().Off().Build()).Error(); err != nil {
				return fmt.Errorf("CLIENT IMPORT-SOURCE OFF: %w", err)
			}
			enabled = false
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("8.1 COMMANDLOG GET LEN RESET", func(t *testing.T) {
		require(t, 8, 1, 0)
		// Verify all three log types accept LEN, GET, and RESET cleanly.
		for _, tc := range []struct {
			name  string
			len   Completed
			get   Completed
			reset Completed
		}{
			{"slow", client.B().CommandlogLen().Slow().Build(), client.B().CommandlogGet().Count(5).Slow().Build(), client.B().CommandlogReset().Slow().Build()},
			{"large-request", client.B().CommandlogLen().LargeRequest().Build(), client.B().CommandlogGet().Count(5).LargeRequest().Build(), client.B().CommandlogReset().LargeRequest().Build()},
			{"large-reply", client.B().CommandlogLen().LargeReply().Build(), client.B().CommandlogGet().Count(5).LargeReply().Build(), client.B().CommandlogReset().LargeReply().Build()},
		} {
			if err := client.Do(ctx, tc.reset).Error(); err != nil {
				t.Fatalf("COMMANDLOG RESET %s: %v", tc.name, err)
			}
			if n, err := client.Do(ctx, tc.len).AsInt64(); err != nil || n != 0 {
				t.Fatalf("COMMANDLOG LEN %s after RESET = %d, %v; want 0", tc.name, n, err)
			}
			if entries, err := client.Do(ctx, tc.get).ToArray(); err != nil || len(entries) != 0 {
				t.Fatalf("COMMANDLOG GET %s after RESET = len(%d), %v; want 0", tc.name, len(entries), err)
			}
		}

		// Record a real slow entry by temporarily setting commandlog-execution-slower-than to 0.
		cfg, err := client.Do(ctx, client.B().ConfigGet().Parameter("commandlog-execution-slower-than").Build()).AsStrMap()
		if err != nil {
			t.Fatalf("CONFIG GET commandlog-execution-slower-than: %v", err)
		}
		prev, ok := cfg["commandlog-execution-slower-than"]
		if !ok {
			t.Fatalf("CONFIG GET commandlog-execution-slower-than missing key in %v", cfg)
		}
		t.Cleanup(func() {
			cctx, ccancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer ccancel()
			if err := client.Do(cctx, client.B().ConfigSet().ParameterValue().ParameterValue("commandlog-execution-slower-than", prev).Build()).Error(); err != nil {
				t.Errorf("restore commandlog-execution-slower-than=%s: %v", prev, err)
			}
			if err := client.Do(cctx, client.B().CommandlogReset().Slow().Build()).Error(); err != nil {
				t.Errorf("cleanup COMMANDLOG RESET slow: %v", err)
			}
		})
		if err := client.Do(ctx, client.B().ConfigSet().ParameterValue().ParameterValue("commandlog-execution-slower-than", "0").Build()).Error(); err != nil {
			t.Fatalf("CONFIG SET commandlog-execution-slower-than 0: %v", err)
		}
		if err := client.Do(ctx, client.B().Ping().Build()).Error(); err != nil {
			t.Fatalf("PING: %v", err)
		}
		if n, err := client.Do(ctx, client.B().CommandlogLen().Slow().Build()).AsInt64(); err != nil || n < 1 {
			t.Fatalf("COMMANDLOG LEN slow after threshold=0 = %d, %v; want >= 1", n, err)
		}
		entries, err := client.Do(ctx, client.B().CommandlogGet().Count(1).Slow().Build()).ToArray()
		if err != nil || len(entries) != 1 {
			t.Fatalf("COMMANDLOG GET 1 slow = len(%d), %v; want 1", len(entries), err)
		}
		if fields, err := entries[0].ToArray(); err != nil || len(fields) == 0 {
			t.Fatalf("COMMANDLOG GET 1 slow[0] = len(%d), %v; want non-empty entry", len(fields), err)
		}
	})
}
