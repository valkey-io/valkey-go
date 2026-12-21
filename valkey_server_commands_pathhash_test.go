package valkey

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"
)

// TestServerCommandsPathHash runs the Valkey 9.2 path hash (PH*) builders against a live server.
// The standalone target defaults to the compatvalkey92 service of docker-compose.yml, and the
// cluster target is read from VALKEY92_CLUSTER_ADDRS (comma separated). An unreachable target
// fails the test, so a server that did not start is not hidden as a skip; a server without
// path hashes is skipped.
func TestServerCommandsPathHash(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	standalone := os.Getenv("VALKEY92_ADDR")
	if standalone == "" {
		standalone = "127.0.0.1:6383"
	}
	t.Run("standalone", func(t *testing.T) { testPathHash(t, []string{standalone}) })
	t.Run("cluster", func(t *testing.T) {
		addrs := os.Getenv("VALKEY92_CLUSTER_ADDRS")
		if addrs == "" {
			t.Skip("VALKEY92_CLUSTER_ADDRS is not set")
		}
		testPathHash(t, strings.Split(addrs, ","))
	})
}

func testPathHash(t *testing.T, addrs []string) {
	client, err := NewClient(ClientOption{InitAddress: addrs})
	if err != nil {
		t.Fatalf("valkey 9.2 is not reachable at %v: %v", addrs, err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	key := "{ph}routes"
	client.Do(ctx, client.B().Del().Key(key).Build())
	defer client.Do(context.Background(), client.B().Del().Key(key).Build())

	if err := client.Do(ctx, client.B().Phset().Key(key).Path("app/api").Fnx().Fields().Numfields(2).FieldValue().FieldValue("backend", "svc").FieldValue("timeout", "30").Build()).Error(); err != nil {
		if strings.Contains(err.Error(), "unknown command") {
			t.Skipf("path hashes are not supported: %v", err)
		}
		t.Fatalf("PHSET: %v", err)
	}
	expectOK := func(name string, cmd Completed) {
		t.Helper()
		if err := client.Do(ctx, cmd).Error(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	expectOK("PHMSET", client.B().Phmset().Key(key).Path("app").Fields().Numfields(1).FieldValue().FieldValue("owner", "core").Path("app/api/v1").Fields().Numfields(1).FieldValue().FieldValue("backend", "v1").Build())

	// read-only commands are tagged so they can be retried and sent to replicas
	for _, cmd := range []Completed{
		client.B().Phget().Key(key).Path("app").Field("owner").Build(),
		client.B().Phgetall().Key(key).Path("app").Build(),
		client.B().Phmget().Key(key).Path("app").Fields().Numfields(1).Field("owner").Build(),
		client.B().Phpathcount().Key(key).Build(),
		client.B().Phpathexists().Key(key).Path("app").Build(),
		client.B().Phpathscan().Key(key).Cursor("0").Build(),
		client.B().Phprefixes().Key(key).Query("app").Build(),
		client.B().Phscan().Key(key).Path("app").Cursor(0).Build(),
	} {
		if !cmd.IsReadOnly() {
			t.Fatalf("%v should be read-only", cmd.Commands())
		}
	}

	if v, err := client.Do(ctx, client.B().Phget().Key(key).Path("app/api").Field("backend", "missing").Build()).ToArray(); err != nil || len(v) != 2 || v[0].string() != "svc" || !v[1].IsNil() {
		t.Fatalf("PHGET: %v %v", v, err)
	}
	if v, err := client.Do(ctx, client.B().Phgetall().Key(key).Path("app/api").Build()).AsStrMap(); err != nil || v["backend"] != "svc" || v["timeout"] != "30" {
		t.Fatalf("PHGETALL: %v %v", v, err)
	}
	if v, err := client.Do(ctx, client.B().Phmget().Key(key).Path("app").Fields().Numfields(1).Field("owner").Path("app/api/v1").Fields().Numfields(2).Field("backend", "missing").Build()).ToArray(); err != nil || len(v) != 3 || v[0].string() != "core" || v[1].string() != "v1" || !v[2].IsNil() {
		t.Fatalf("PHMGET: %v %v", v, err)
	}
	if v, err := client.Do(ctx, client.B().Phpathexists().Key(key).Path("app/api").Build()).AsInt64(); err != nil || v != 1 {
		t.Fatalf("PHPATHEXISTS: %v %v", v, err)
	}
	if v, err := client.Do(ctx, client.B().Phpathcount().Key(key).Prefix("app/").Build()).AsInt64(); err != nil || v != 2 {
		t.Fatalf("PHPATHCOUNT: %v %v", v, err)
	}
	if v, err := client.Do(ctx, client.B().Phpathscan().Key(key).Cursor("0").Prefix("app").Count(10).Build()).AsScanEntry(); err != nil || strings.Join(v.Elements, ",") != "app,app/api,app/api/v1" {
		t.Fatalf("PHPATHSCAN: %v %v", v, err)
	}
	if v, err := client.Do(ctx, client.B().Phscan().Key(key).Path("app/api").Cursor(0).Match("back*").Count(10).Build()).AsScanEntry(); err != nil || strings.Join(v.Elements, ",") != "backend,svc" {
		t.Fatalf("PHSCAN: %v %v", v, err)
	}
	if v, err := client.Do(ctx, client.B().Phprefixes().Key(key).Query("app/api/v1/users").Count(2).Build()).AsStrSlice(); err != nil || strings.Join(v, ",") != "app/api/v1,app/api" {
		t.Fatalf("PHPREFIXES: %v %v", v, err)
	}

	// client-side caching: the second read is served locally until a write invalidates it
	cached := func() ValkeyResult {
		return client.DoCache(ctx, client.B().Phget().Key(key).Path("app/api").Field("backend").Cache(), time.Minute)
	}
	if r := cached(); r.Error() != nil || r.IsCacheHit() {
		t.Fatalf("PHGET cache miss expected: %v", r.Error())
	}
	if r := cached(); r.Error() != nil || !r.IsCacheHit() {
		t.Fatalf("PHGET cache hit expected: %v", r.Error())
	}
	expectOK("PHSET FXX", client.B().Phset().Key(key).Path("app/api").Fxx().Fields().Numfields(1).FieldValue().FieldValue("backend", "svc2").Build())
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if v, err := cached().ToArray(); err == nil && len(v) == 1 && v[0].string() == "svc2" {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("PHGET was not invalidated: %v %v", v, err)
		}
	}

	if v, err := client.Do(ctx, client.B().Phdel().Key(key).Path("app/api").Field("timeout").Build()).AsInt64(); err != nil || v != 1 {
		t.Fatalf("PHDEL: %v %v", v, err)
	}
	if v, err := client.Do(ctx, client.B().Phpathdel().Key(key).Path("app/").Withsubpaths().Build()).AsInt64(); err != nil || v != 2 {
		t.Fatalf("PHPATHDEL: %v %v", v, err)
	}
	if v, err := client.Do(ctx, client.B().Phpathcount().Key(key).Build()).AsInt64(); err != nil || v != 1 {
		t.Fatalf("PHPATHCOUNT after PHPATHDEL: %v %v", v, err)
	}
}
