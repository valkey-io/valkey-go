package valkey

import (
	"context"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestServerCommandsDataIntegration runs the Valkey 9.0-9.2 data command options and the hash TTL
// routing against the compatvalkey92 service of docker-compose.yml. Each subtest runs from the
// Valkey version that added its option and skips on older servers. An unreachable server fails
// the test.
func TestServerCommandsDataIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	const addr = "127.0.0.1:6383"
	resp3 := dataTestClient(t, ClientOption{InitAddress: []string{addr}})
	resp2 := dataTestClient(t, ClientOption{InitAddress: []string{addr}, AlwaysRESP2: true, DisableCache: true})
	version := dataTestVersion(t, resp3)
	ctx := context.Background()

	since := func(t *testing.T, minVersion string) {
		t.Helper()
		if !dataVersionAtLeast(version, minVersion) {
			t.Skipf("needs Valkey %s or later; the server is %q", minVersion, version)
		}
	}
	protocols := []struct {
		name   string
		client Client
	}{{"RESP3", resp3}, {"RESP2", resp2}}

	t.Run("HSETEX NX XX", func(t *testing.T) {
		since(t, "9.1")
		for _, p := range protocols {
			c, key := p.client, dataTestKey(t, p.client, p.name)
			dataExpectInt(t, c.Do(ctx, c.B().Hsetex().Key(key).Xx().Fields().Numfields(1).FieldValue().FieldValue("f", "v").Build()), 0)
			dataExpectInt(t, c.Do(ctx, c.B().Exists().Key(key).Build()), 0)
			dataExpectInt(t, c.Do(ctx, c.B().Hsetex().Key(key).Nx().Ex(100).Fields().Numfields(1).FieldValue().FieldValue("f", "v").Build()), 1)
			dataExpectInt(t, c.Do(ctx, c.B().Hsetex().Key(key).Nx().Fields().Numfields(1).FieldValue().FieldValue("f", "v2").Build()), 0)
			dataExpectStr(t, c.Do(ctx, c.B().Hget().Key(key).Field("f").Build()), "v")
			dataExpectInt(t, c.Do(ctx, c.B().Hsetex().Key(key).Xx().Keepttl().Fields().Numfields(1).FieldValue().FieldValue("f", "v2").Build()), 1)
			dataExpectStr(t, c.Do(ctx, c.B().Hget().Key(key).Field("f").Build()), "v2")
		}
	})

	t.Run("INCREX NX XX", func(t *testing.T) {
		since(t, "9.2")
		for _, p := range protocols {
			c, key := p.client, dataTestKey(t, p.client, p.name)
			dataExpectInts(t, c.Do(ctx, c.B().Increx().Key(key).Xx().Byint(2).Build()), 0, 0)
			dataExpectInt(t, c.Do(ctx, c.B().Exists().Key(key).Build()), 0)
			dataExpectInts(t, c.Do(ctx, c.B().Increx().Key(key).Nx().Byint(5).Build()), 5, 5)
			dataExpectInts(t, c.Do(ctx, c.B().Increx().Key(key).Nx().Byint(5).Build()), 5, 0)
			dataExpectInts(t, c.Do(ctx, c.B().Increx().Key(key).Xx().Byint(2).Build()), 7, 2)
		}
	})

	t.Run("MOVE REPLACE", func(t *testing.T) {
		since(t, "9.2")
		db1 := dataTestClient(t, ClientOption{InitAddress: []string{addr}, SelectDB: 1})
		key := dataTestKey(t, resp3, "move")
		dataTestKey(t, db1, "move") // removes the same key from db 1 after the test
		dataExpectOK(t, resp3.Do(ctx, resp3.B().Set().Key(key).Value("from-0").Build()))
		dataExpectOK(t, db1.Do(ctx, db1.B().Set().Key(key).Value("from-1").Build()))
		dataExpectInt(t, resp3.Do(ctx, resp3.B().Move().Key(key).Db(1).Build()), 0)
		dataExpectInt(t, resp3.Do(ctx, resp3.B().Move().Key(key).Db(1).Replace().Build()), 1)
		dataExpectInt(t, resp3.Do(ctx, resp3.B().Exists().Key(key).Build()), 0)
		dataExpectStr(t, db1.Do(ctx, db1.B().Get().Key(key).Build()), "from-0")
	})

	t.Run("SISMEMBER XX", func(t *testing.T) {
		since(t, "9.2")
		for _, p := range protocols {
			c, key := p.client, dataTestKey(t, p.client, p.name)
			dataExpectInt(t, c.Do(ctx, c.B().Sismember().Key(key).Member("m").Xx().Build()), -1)
			dataExpectInt(t, c.Do(ctx, c.B().Sismember().Key(key).Member("m").Build()), 0)
			dataExpectInt(t, c.DoCache(ctx, c.B().Sismember().Key(key).Member("m").Xx().Cache(), time.Minute), -1)
			dataExpectInt(t, c.Do(ctx, c.B().Sadd().Key(key).Member("m").Build()), 1)
			dataExpectInt(t, c.Do(ctx, c.B().Sismember().Key(key).Member("m").Xx().Build()), 1)
			dataExpectInt(t, c.Do(ctx, c.B().Sismember().Key(key).Member("other").Xx().Build()), 0)
		}
	})

	t.Run("ZRANGE family XX", func(t *testing.T) {
		since(t, "9.2")
		for _, p := range protocols {
			c, key := p.client, dataTestKey(t, p.client, p.name)
			withXX := func() []Completed {
				return []Completed{
					c.B().Zrange().Key(key).Min("0").Max("-1").Xx().Build(),
					c.B().Zrangebylex().Key(key).Min("-").Max("+").Xx().Build(),
					c.B().Zrangebyscore().Key(key).Min("-inf").Max("+inf").Xx().Build(),
					c.B().Zrevrange().Key(key).Start(0).Stop(-1).Xx().Build(),
					c.B().Zrevrangebylex().Key(key).Max("+").Min("-").Xx().Build(),
					c.B().Zrevrangebyscore().Key(key).Max("+inf").Min("-inf").Xx().Build(),
				}
			}
			// a missing key replies null with XX, and an empty array without it
			for _, cmd := range withXX() {
				name := cmd.Commands()[0]
				if r := c.Do(ctx, cmd); !IsValkeyNil(r.Error()) {
					t.Fatalf("%s %s XX on a missing key: want null, got %v %v", p.name, name, r.val, r.Error())
				}
			}
			if v, err := c.Do(ctx, c.B().Zrange().Key(key).Min("0").Max("-1").Build()).AsStrSlice(); err != nil || len(v) != 0 {
				t.Fatalf("%s ZRANGE without XX on a missing key: want an empty array, got %v %v", p.name, v, err)
			}
			if r := c.DoCache(ctx, c.B().Zrange().Key(key).Min("0").Max("-1").Xx().Cache(), time.Minute); !IsValkeyNil(r.Error()) {
				t.Fatalf("%s cached ZRANGE XX on a missing key: want null, got %v %v", p.name, r.val, r.Error())
			}
			dataExpectInt(t, c.Do(ctx, c.B().Zadd().Key(key).ScoreMember().ScoreMember(1, "a").ScoreMember(2, "b").Build()), 2)
			want := [][]string{{"a", "b"}, {"a", "b"}, {"a", "b"}, {"b", "a"}, {"b", "a"}, {"b", "a"}}
			for i, cmd := range withXX() {
				name := cmd.Commands()[0]
				v, err := c.Do(ctx, cmd).AsStrSlice()
				if err != nil || !reflect.DeepEqual(v, want[i]) {
					t.Fatalf("%s %s XX: want %v, got %v %v", p.name, name, want[i], v, err)
				}
			}
		}
	})

	t.Run("GEOSEARCH BYPOLYGON without FROM", func(t *testing.T) {
		since(t, "9.0")
		for _, p := range protocols {
			c := p.client
			src, dst := dataTestKey(t, c, p.name+"-src"), dataTestKey(t, c, p.name+"-dst")
			dataExpectInt(t, c.Do(ctx, c.B().Geoadd().Key(src).LongitudeLatitudeMember().
				LongitudeLatitudeMember(0.005, 0.005, "inside").LongitudeLatitudeMember(5, 5, "outside").Build()), 2)
			search := c.B().Geosearch().Key(src).NumVertices(4).
				Longitude(0).Latitude(0).Longitude(0.01).Latitude(0).Longitude(0.01).Latitude(0.01).Longitude(0).Latitude(0.01)
			if v, err := c.Do(ctx, search.Asc().Build()).AsStrSlice(); err != nil || !reflect.DeepEqual(v, []string{"inside"}) {
				t.Fatalf("%s GEOSEARCH BYPOLYGON: %v %v", p.name, v, err)
			}
			storeSquare := c.B().Geosearchstore().Destination(dst).Source(src).NumVertices(4).
				Longitude(0).Latitude(0).Longitude(0.01).Latitude(0).Longitude(0.01).Latitude(0.01).Longitude(0).Latitude(0.01)
			dataExpectInt(t, c.Do(ctx, storeSquare.Build()), 1)
			if v, err := c.Do(ctx, c.B().Zrange().Key(dst).Min("0").Max("-1").Build()).AsStrSlice(); err != nil || !reflect.DeepEqual(v, []string{"inside"}) {
				t.Fatalf("%s GEOSEARCHSTORE BYPOLYGON: %v %v", p.name, v, err)
			}
		}
	})

	t.Run("hash TTL commands are read-only and cacheable", func(t *testing.T) {
		since(t, "9.0")
		writer := dataTestClient(t, ClientOption{InitAddress: []string{addr}})
		key := dataTestKey(t, resp3, "httl")
		at := time.Now().Add(time.Hour).Unix()
		dataExpectInt(t, resp3.Do(ctx, resp3.B().Hset().Key(key).FieldValue().FieldValue("f", "v").Build()), 1)
		dataExpectInts(t, resp3.Do(ctx, resp3.B().Hexpireat().Key(key).UnixTimeSeconds(at).Fields().Numfields(1).Field("f").Build()), 1)

		// exact expiry, over both protocols
		for _, p := range protocols {
			c := p.client
			dataExpectInts(t, c.Do(ctx, c.B().Hexpiretime().Key(key).Fields().Numfields(1).Field("f").Build()), at)
			dataExpectInts(t, c.Do(ctx, c.B().Hpexpiretime().Key(key).Fields().Numfields(1).Field("f").Build()), at*1000)
			if v, err := c.Do(ctx, c.B().Httl().Key(key).Fields().Numfields(1).Field("f").Build()).AsIntSlice(); err != nil || len(v) != 1 || v[0] <= 0 || v[0] > 3600 {
				t.Fatalf("%s HTTL: %v %v", p.name, v, err)
			}
			if v, err := c.Do(ctx, c.B().Hpttl().Key(key).Fields().Numfields(1).Field("f").Build()).AsIntSlice(); err != nil || len(v) != 1 || v[0] <= 0 || v[0] > 3600*1000 {
				t.Fatalf("%s HPTTL: %v %v", p.name, v, err)
			}
		}

		// the commands are tagged read-only, so they can be retried and sent to replicas
		for _, cmd := range []Completed{
			resp3.B().Httl().Key(key).Fields().Numfields(1).Field("f").Build(),
			resp3.B().Hpttl().Key(key).Fields().Numfields(1).Field("f").Build(),
			resp3.B().Hexpiretime().Key(key).Fields().Numfields(1).Field("f").Build(),
			resp3.B().Hpexpiretime().Key(key).Fields().Numfields(1).Field("f").Build(),
		} {
			if !cmd.IsReadOnly() {
				t.Fatalf("%v should be read-only", cmd.Commands())
			}
		}

		// client-side caching: a change made by another client invalidates the cached reply
		cached := func() ValkeyResult {
			return resp3.DoCache(ctx, resp3.B().Hexpiretime().Key(key).Fields().Numfields(1).Field("f").Cache(), time.Minute)
		}
		if r := cached(); r.Error() != nil || r.IsCacheHit() {
			t.Fatalf("HEXPIRETIME: want a cache miss, got %v", r.Error())
		}
		if r := cached(); r.Error() != nil || !r.IsCacheHit() {
			t.Fatalf("HEXPIRETIME: want a cache hit, got %v", r.Error())
		}
		dataExpectInts(t, writer.Do(ctx, writer.B().Hexpireat().Key(key).UnixTimeSeconds(at+60).Fields().Numfields(1).Field("f").Build()), 1)
		for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
			if v, err := cached().AsIntSlice(); err == nil && len(v) == 1 && v[0] == at+60 {
				break
			} else if time.Now().After(deadline) {
				t.Fatalf("HEXPIRETIME was not invalidated: %v %v", v, err)
			}
		}
	})
}

func dataTestClient(t *testing.T, option ClientOption) Client {
	t.Helper()
	c, err := NewClient(option)
	if err != nil {
		t.Fatalf("cannot connect to %v: %v", option.InitAddress, err)
	}
	t.Cleanup(c.Close)
	return c
}

// dataTestRun differs between test runs, so keys left by an earlier run are never reused.
var dataTestRun = strconv.FormatInt(time.Now().UnixNano(), 36)

// dataTestKey returns a key that no other test or earlier run uses, and deletes it with c after the test.
func dataTestKey(t *testing.T, c Client, name string) string {
	t.Helper()
	key := fmt.Sprintf("{%s:%s}:%s", t.Name(), dataTestRun, name)
	t.Cleanup(func() { c.Do(context.Background(), c.B().Del().Key(key).Build()) })
	return key
}

// dataTestVersion returns valkey_version from INFO server, or "" for a server that is not Valkey.
func dataTestVersion(t *testing.T, c Client) string {
	t.Helper()
	info, err := c.Do(context.Background(), c.B().Info().Section("server").Build()).ToString()
	if err != nil {
		t.Fatalf("INFO server: %v", err)
	}
	for _, line := range strings.Split(info, "\n") {
		if v, ok := strings.CutPrefix(strings.TrimSpace(line), "valkey_version:"); ok {
			return v
		}
	}
	return ""
}

// dataVersionAtLeast compares dotted versions numerically and ignores a -rc or similar suffix.
func dataVersionAtLeast(version, minVersion string) bool {
	if version == "" {
		return false
	}
	core, _, _ := strings.Cut(version, "-")
	have, want := strings.Split(core, "."), strings.Split(minVersion, ".")
	for i := range want {
		w, _ := strconv.Atoi(want[i])
		h := 0
		if i < len(have) {
			h, _ = strconv.Atoi(have[i])
		}
		if h != w {
			return h > w
		}
	}
	return true
}

func dataExpectOK(t *testing.T, r ValkeyResult) {
	t.Helper()
	if err := r.Error(); err != nil {
		t.Fatal(err)
	}
}

func dataExpectInt(t *testing.T, r ValkeyResult, want int64) {
	t.Helper()
	if v, err := r.AsInt64(); err != nil || v != want {
		t.Fatalf("want %d, got %v %v", want, v, err)
	}
}

func dataExpectInts(t *testing.T, r ValkeyResult, want ...int64) {
	t.Helper()
	if v, err := r.AsIntSlice(); err != nil || !reflect.DeepEqual(v, want) {
		t.Fatalf("want %v, got %v %v", want, v, err)
	}
}

func dataExpectStr(t *testing.T, r ValkeyResult, want string) {
	t.Helper()
	if v, err := r.ToString(); err != nil || v != want {
		t.Fatalf("want %q, got %q %v", want, v, err)
	}
}
