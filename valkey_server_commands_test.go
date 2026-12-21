package valkey

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/valkey-io/valkey-go/internal/cmds"
)

// Live tests run against the servers in docker-compose.yml. CI runs the tests whose
// names contain "Integration" once per Valkey line, 7.2 to 9.2 (the valkey-versions
// job in .github/workflows/build.yml; locally, set VALKEY_VERSION, for example
// VALKEY_VERSION=9.2, before docker compose up). A live test of a command or option
// that older servers don't have should therefore call since first, and take its keys
// from uniqueKey:
//
//	func TestSismemberXXIntegration(t *testing.T) {
//		client := ... // a client for 127.0.0.1:6379
//		since(t, client, "9.2")
//		key := uniqueKey(t, "set")
//		...
//	}

// serverVersion is the engine and version that INFO server reports.
type serverVersion struct {
	engine  string // "valkey" or "redis"
	version string // for example "9.2.2"
}

func (v serverVersion) String() string {
	return v.engine + " " + v.version
}

// atLeast reports whether v is Valkey minVersion or later. A Redis server never is.
func (v serverVersion) atLeast(minVersion string) (bool, error) {
	ok, err := serverVersionAtLeast(v.version, minVersion)
	return ok && v.engine == "valkey", err
}

// detectServerVersion asks the server behind c for its engine and version. On a
// cluster, INFO goes to one node; the nodes in docker-compose.yml share a version.
func detectServerVersion(t testing.TB, c Client) serverVersion {
	t.Helper()
	info, err := c.Do(context.Background(), c.B().Info().Section("server").Build()).ToString()
	if err != nil {
		t.Fatalf("INFO server: %v", err)
	}
	v := parseInfoServer(info)
	if v.version == "" {
		t.Fatalf("INFO server reports no version: %q", info)
	}
	return v
}

// since skips the test unless the server behind c is Valkey minVersion or later,
// for example since(t, client, "9.2").
func since(t testing.TB, c Client, minVersion string) {
	t.Helper()
	v := detectServerVersion(t, c)
	ok, err := v.atLeast(minVersion)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Skipf("needs Valkey %s or later; the server is %s", minVersion, v)
	}
}

var (
	uniqueKeyRun  = strconv.FormatInt(time.Now().UnixNano(), 36) // differs between test runs
	uniqueKeySeq  atomic.Uint64
	uniqueKeyTags sync.Map // testing.TB -> the hash tag of its keys
)

// uniqueKey returns the key called name for the running test. No other test, and no
// earlier run, uses it. All keys of one test share a hash tag, so a test can pass
// several of them to one command on a cluster.
func uniqueKey(t testing.TB, name string) string {
	t.Helper()
	tag, ok := uniqueKeyTags.Load(t)
	if !ok {
		var loaded bool
		tag, loaded = uniqueKeyTags.LoadOrStore(t, fmt.Sprintf("%s:%s:%d", t.Name(), uniqueKeyRun, uniqueKeySeq.Add(1)))
		if !loaded {
			t.Cleanup(func() { uniqueKeyTags.Delete(t) })
		}
	}
	return "{" + tag.(string) + "}:" + name
}

// parseInfoServer reads the engine and version from an INFO server reply. Valkey
// reports valkey_version next to a redis_version kept at 7.2.4 for compatibility.
func parseInfoServer(info string) serverVersion {
	v := serverVersion{engine: "redis"}
	for _, line := range strings.Split(info, "\n") {
		line = strings.TrimSpace(line)
		if s, ok := strings.CutPrefix(line, "valkey_version:"); ok {
			return serverVersion{engine: "valkey", version: s}
		}
		if s, ok := strings.CutPrefix(line, "redis_version:"); ok {
			v.version = s
		}
		if line == "server_name:valkey" {
			v.engine = "valkey"
		}
	}
	return v
}

// serverVersionAtLeast compares dotted versions numerically, so 9.10 is newer than 9.9. A
// pre-release or build suffix on version, as in 9.1.0-rc1, is ignored.
func serverVersionAtLeast(version, minVersion string) (bool, error) {
	m, err := serverVersionNumbers(minVersion)
	if err != nil {
		return false, fmt.Errorf("invalid minimum version %q", minVersion)
	}
	core, _, _ := strings.Cut(version, "-")
	core, _, _ = strings.Cut(core, "+")
	v, err := serverVersionNumbers(core)
	if err != nil {
		return false, fmt.Errorf("invalid server version %q", version)
	}
	for i, n := range m {
		var have int
		if i < len(v) {
			have = v[i]
		}
		if have != n {
			return have > n, nil
		}
	}
	return true, nil
}

func serverVersionNumbers(s string) ([]int, error) {
	parts := strings.Split(s, ".")
	nums := make([]int, len(parts))
	for i, p := range parts {
		n, err := strconv.Atoi(p)
		if err != nil || n < 0 || strings.HasPrefix(p, "+") {
			return nil, fmt.Errorf("invalid version %q", s)
		}
		nums[i] = n
	}
	return nums, nil
}

func TestParseInfoServer(t *testing.T) {
	for _, c := range []struct {
		info string
		want serverVersion
	}{
		{"# Server\r\nredis_version:7.2.4\r\nserver_name:valkey\r\nvalkey_version:9.2.2\r\n", serverVersion{"valkey", "9.2.2"}},
		{"# Server\r\nredis_version:7.2.12\r\nserver_name:valkey\r\n", serverVersion{"valkey", "7.2.12"}},
		{"# Server\r\nredis_version:7.4.0\r\nredis_git_sha1:00000000\r\n", serverVersion{"redis", "7.4.0"}},
		{"txt:# Server\r\nvalkey_version:8.1.13\r\n", serverVersion{"valkey", "8.1.13"}},
		{"# Server\r\n", serverVersion{"redis", ""}},
	} {
		if got := parseInfoServer(c.info); got != c.want {
			t.Errorf("parseInfoServer(%q) = %v, want %v", c.info, got, c.want)
		}
	}
}

func TestServerVersionAtLeast(t *testing.T) {
	for _, c := range []struct {
		version, minVersion string
		want, wantErr       bool
	}{
		{"9.2.2", "9.2", true, false},
		{"9.2.0", "9.2", true, false},
		{"9.2.0-rc1", "9.2", true, false},
		{"9.2.0+build1", "9.2", true, false},
		{"9.1.5", "9.2", false, false},
		{"8.1.13", "8.1.1", true, false},
		{"8.1.0", "8.1.1", false, false},
		{"9.10.0", "9.9", true, false},
		{"7.2.12", "8.0", false, false},
		{"9.2.2", "v9.2", false, true},
		{"9.2.2", "9.x", false, true},
		{"9.2.2", "", false, true},
		{"9.2.2", "9.-1", false, true},
		{"9.2.2", "9.+1", false, true},
		{"", "9.2", false, true},
		{"bad", "9.2", false, true},
	} {
		got, err := serverVersionAtLeast(c.version, c.minVersion)
		if (err != nil) != c.wantErr || got != c.want {
			t.Errorf("serverVersionAtLeast(%q, %q) = %v, %v; want %v, error %v", c.version, c.minVersion, got, err, c.want, c.wantErr)
		}
	}
}

func TestServerVersionAtLeastEngine(t *testing.T) {
	for _, c := range []struct {
		v    serverVersion
		min  string
		want bool
	}{
		{serverVersion{"valkey", "9.2.2"}, "9.2", true},
		{serverVersion{"valkey", "9.1.5"}, "9.2", false},
		{serverVersion{"redis", "9.2.0"}, "9.2", false},
	} {
		if got, err := c.v.atLeast(c.min); err != nil || got != c.want {
			t.Errorf("%v.atLeast(%q) = %v, %v; want %v", c.v, c.min, got, err, c.want)
		}
	}
}

func TestUniqueKey(t *testing.T) {
	a, b := uniqueKey(t, "a"), uniqueKey(t, "b")
	if a == b {
		t.Fatalf("uniqueKey gave %q for two names", a)
	}
	if again := uniqueKey(t, "a"); again != a {
		t.Fatalf("uniqueKey(t, %q) gave %q, then %q", "a", a, again)
	}
	slot := func(key string) uint16 {
		cmd := cmds.NewBuilder(cmds.InitSlot).Get().Key(key).Build()
		return cmd.Slot()
	}
	if slot(a) != slot(b) {
		t.Fatalf("%q and %q are in different slots", a, b)
	}
	t.Run("subtest", func(t *testing.T) {
		if k := uniqueKey(t, "a"); k == a {
			t.Fatalf("a subtest got its parent's key %q", k)
		}
	})
}

func TestServerVersionIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	for _, c := range []struct {
		name string
		opt  ClientOption
	}{
		{"standalone", ClientOption{InitAddress: []string{"127.0.0.1:6379"}}},
		{"cluster", ClientOption{InitAddress: []string{"127.0.0.1:7001", "127.0.0.1:7002", "127.0.0.1:7003"}}},
		{"sentinel", ClientOption{InitAddress: []string{"127.0.0.1:26379"}, Sentinel: SentinelOption{MasterSet: "test"}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			client, err := NewClient(c.opt)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			v := detectServerVersion(t, client)
			if ok, err := v.atLeast("7.2"); err != nil || !ok {
				t.Fatalf("the server is %s, want Valkey 7.2 or later (%v)", v, err)
			}
			// CI's valkey-versions job picks the Valkey line with VALKEY_VERSION.
			if want := os.Getenv("VALKEY_VERSION"); want != "" && !strings.HasPrefix(v.version, want+".") {
				t.Fatalf("the server is %s, want Valkey %s (VALKEY_VERSION)", v, want)
			}
			t.Logf("%s", v)
		})
	}
}
