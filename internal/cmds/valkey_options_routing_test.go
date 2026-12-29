package cmds

import (
	"reflect"
	"testing"
)

// TestValkeyOptionsRouting covers the Valkey 9.0-9.2 options and the hash TTL routing added to
// the generated builders. Each case also checks that the chains that existed before still build
// the same command.
func TestValkeyOptionsRouting(t *testing.T) {
	b := NewBuilder(InitSlot)
	expect := func(t *testing.T, got Completed, want ...string) {
		t.Helper()
		if cmd := got.Commands(); !reflect.DeepEqual(cmd, want) {
			t.Fatalf("got %v, want %v", cmd, want)
		}
	}
	expectCache := func(t *testing.T, got Cacheable, want ...string) {
		t.Helper()
		if cmd := got.Commands(); !reflect.DeepEqual(cmd, want) {
			t.Fatalf("got %v, want %v", cmd, want)
		}
	}

	t.Run("HSETEX NX XX", func(t *testing.T) {
		expect(t, b.Hsetex().Key("k").Nx().Fnx().Ex(10).Fields().Numfields(1).FieldValue().FieldValue("f", "v").Build(),
			"HSETEX", "k", "NX", "FNX", "EX", "10", "FIELDS", "1", "f", "v")
		expect(t, b.Hsetex().Key("k").Xx().Keepttl().Fields().Numfields(1).FieldValue().FieldValue("f", "v").Build(),
			"HSETEX", "k", "XX", "KEEPTTL", "FIELDS", "1", "f", "v")
		expect(t, b.Hsetex().Key("k").Fxx().Px(5).Fields().Numfields(1).FieldValue().FieldValue("f", "v").Build(),
			"HSETEX", "k", "FXX", "PX", "5", "FIELDS", "1", "f", "v")
	})

	t.Run("INCREX NX XX", func(t *testing.T) {
		expect(t, b.Increx().Key("k").Nx().Byint(2).ExSeconds(10).Build(), "INCREX", "k", "NX", "BYINT", "2", "EX", "10")
		expect(t, b.Increx().Key("k").Xx().Build(), "INCREX", "k", "XX")
		expect(t, b.Increx().Key("k").Byfloat(1.5).Lbound(0).Ubound(10).Saturate().Build(),
			"INCREX", "k", "BYFLOAT", "1.5", "LBOUND", "0", "UBOUND", "10", "SATURATE")
	})

	t.Run("MOVE REPLACE", func(t *testing.T) {
		expect(t, b.Move().Key("k").Db(1).Replace().Build(), "MOVE", "k", "1", "REPLACE")
		expect(t, b.Move().Key("k").Db(1).Build(), "MOVE", "k", "1")
	})

	t.Run("SISMEMBER XX", func(t *testing.T) {
		expect(t, b.Sismember().Key("k").Member("m").Xx().Build(), "SISMEMBER", "k", "m", "XX")
		expectCache(t, b.Sismember().Key("k").Member("m").Xx().Cache(), "SISMEMBER", "k", "m", "XX")
		expectCache(t, b.Sismember().Key("k").Member("m").Cache(), "SISMEMBER", "k", "m")
		if cmd := b.Sismember().Key("k").Member("m").Xx().Build(); !cmd.IsReadOnly() {
			t.Fatal("SISMEMBER XX should be read-only")
		}
	})

	t.Run("ZRANGE family XX", func(t *testing.T) {
		expect(t, b.Zrange().Key("k").Min("0").Max("-1").Withscores().Xx().Build(), "ZRANGE", "k", "0", "-1", "WITHSCORES", "XX")
		expect(t, b.Zrange().Key("k").Min("0").Max("10").Byscore().Rev().Limit(0, 2).Xx().Build(),
			"ZRANGE", "k", "0", "10", "BYSCORE", "REV", "LIMIT", "0", "2", "XX")
		expectCache(t, b.Zrange().Key("k").Min("0").Max("-1").Xx().Cache(), "ZRANGE", "k", "0", "-1", "XX")
		expect(t, b.Zrangebylex().Key("k").Min("-").Max("+").Limit(0, 1).Xx().Build(), "ZRANGEBYLEX", "k", "-", "+", "LIMIT", "0", "1", "XX")
		expect(t, b.Zrangebyscore().Key("k").Min("0").Max("1").Withscores().Xx().Build(), "ZRANGEBYSCORE", "k", "0", "1", "WITHSCORES", "XX")
		expect(t, b.Zrevrange().Key("k").Start(0).Stop(-1).Xx().Build(), "ZREVRANGE", "k", "0", "-1", "XX")
		expect(t, b.Zrevrangebylex().Key("k").Max("+").Min("-").Xx().Build(), "ZREVRANGEBYLEX", "k", "+", "-", "XX")
		expectCache(t, b.Zrevrangebyscore().Key("k").Max("1").Min("0").Limit(0, 1).Xx().Cache(),
			"ZREVRANGEBYSCORE", "k", "1", "0", "LIMIT", "0", "1", "XX")
		expect(t, b.Zrange().Key("k").Min("0").Max("-1").Withscores().Build(), "ZRANGE", "k", "0", "-1", "WITHSCORES")
	})

	t.Run("GEOSEARCH BYPOLYGON without FROM", func(t *testing.T) {
		expect(t, b.Geosearch().Key("k").NumVertices(3).Longitude(0).Latitude(0).Longitude(1).Latitude(0).Longitude(0).Latitude(1).Asc().Build(),
			"GEOSEARCH", "k", "BYPOLYGON", "3", "0", "0", "1", "0", "0", "1", "ASC")
		expectCache(t, b.Geosearch().Key("k").NumVertices(3).Longitude(0).Latitude(0).Longitude(1).Latitude(0).Longitude(0).Latitude(1).Cache(),
			"GEOSEARCH", "k", "BYPOLYGON", "3", "0", "0", "1", "0", "0", "1")
		expect(t, b.Geosearchstore().Destination("{g}d").Source("{g}s").NumVertices(3).Longitude(0).Latitude(0).Longitude(1).Latitude(0).Longitude(0).Latitude(1).Storedist().Build(),
			"GEOSEARCHSTORE", "{g}d", "{g}s", "BYPOLYGON", "3", "0", "0", "1", "0", "0", "1", "STOREDIST")
		expect(t, b.Geosearch().Key("k").Frommember("m").Byradius(1).Km().Build(), "GEOSEARCH", "k", "FROMMEMBER", "m", "BYRADIUS", "1", "km")
		expect(t, b.Geosearchstore().Destination("{g}d").Source("{g}s").Fromlonlat(1, 2).Bybox(1).Height(2).M().Build(),
			"GEOSEARCHSTORE", "{g}d", "{g}s", "FROMLONLAT", "1", "2", "BYBOX", "1", "2", "m")
	})

	t.Run("hash TTL commands are read-only and cacheable", func(t *testing.T) {
		for _, c := range []struct {
			build Completed
			cache Cacheable
			name  string
		}{
			{b.Httl().Key("k").Fields().Numfields(1).Field("f").Build(), b.Httl().Key("k").Fields().Numfields(1).Field("f").Cache(), "HTTL"},
			{b.Hpttl().Key("k").Fields().Numfields(1).Field("f").Build(), b.Hpttl().Key("k").Fields().Numfields(1).Field("f").Cache(), "HPTTL"},
			{b.Hexpiretime().Key("k").Fields().Numfields(1).Field("f").Build(), b.Hexpiretime().Key("k").Fields().Numfields(1).Field("f").Cache(), "HEXPIRETIME"},
			{b.Hpexpiretime().Key("k").Fields().Numfields(1).Field("f").Build(), b.Hpexpiretime().Key("k").Fields().Numfields(1).Field("f").Cache(), "HPEXPIRETIME"},
		} {
			if !c.build.IsReadOnly() {
				t.Fatalf("%s should be read-only", c.name)
			}
			expect(t, c.build, c.name, "k", "FIELDS", "1", "f")
			expectCache(t, c.cache, c.name, "k", "FIELDS", "1", "f")
		}
	})
}
