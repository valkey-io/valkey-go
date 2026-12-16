package valkey

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/valkey-io/valkey-go/internal/cmds"
)

// These live integration tests exercise Valkey 8.0–9.2 commands and options whose builders
// are already present on main, plus numbered cluster databases (cluster-databases > 1).

type inMainServerVersion struct {
	valkey              bool
	major, minor, patch int
}

func parseInMainVersionTuple(raw string) (int, int, int, error) {
	if idx := strings.IndexAny(raw, "-+"); idx >= 0 {
		raw = raw[:idx]
	}
	parts := strings.Split(strings.TrimSpace(raw), ".")
	if len(parts) < 2 || len(parts) > 3 {
		return 0, 0, 0, fmt.Errorf("invalid version %q", raw)
	}
	major, err := strconv.Atoi(parts[0])
	if err != nil {
		return 0, 0, 0, fmt.Errorf("invalid major in %q: %w", raw, err)
	}
	minor, err := strconv.Atoi(parts[1])
	if err != nil {
		return 0, 0, 0, fmt.Errorf("invalid minor in %q: %w", raw, err)
	}
	patch := 0
	if len(parts) == 3 {
		patch, err = strconv.Atoi(parts[2])
		if err != nil {
			return 0, 0, 0, fmt.Errorf("invalid patch in %q: %w", raw, err)
		}
	}
	return major, minor, patch, nil
}

func (v inMainServerVersion) atLeast(t *testing.T, minVer string) bool {
	t.Helper()
	major, minor, patch, err := parseInMainVersionTuple(minVer)
	if err != nil {
		t.Fatalf("invalid minimum version %q: %v", minVer, err)
	}
	if v.major != major {
		return v.major > major
	}
	if v.minor != minor {
		return v.minor > minor
	}
	return v.patch >= patch
}

func (v inMainServerVersion) String() string {
	return fmt.Sprintf("%d.%d.%d", v.major, v.minor, v.patch)
}

func detectInMainServerVersion(t *testing.T, client Client) inMainServerVersion {
	t.Helper()
	info, err := client.Do(context.Background(), client.B().Info().Section("server").Build()).ToString()
	if err != nil {
		t.Fatalf("INFO server: %v", err)
	}
	var isValkey bool
	var valkeyVer, redisVer string
	for _, line := range strings.Split(info, "\n") {
		line = strings.TrimSpace(line)
		if v, ok := strings.CutPrefix(line, "server_name:"); ok && strings.EqualFold(strings.TrimSpace(v), "valkey") {
			isValkey = true
		} else if v, ok := strings.CutPrefix(line, "valkey_version:"); ok {
			isValkey = true
			valkeyVer = strings.TrimSpace(v)
		} else if v, ok := strings.CutPrefix(line, "redis_version:"); ok {
			redisVer = strings.TrimSpace(v)
		}
	}
	if !isValkey {
		return inMainServerVersion{}
	}
	raw := valkeyVer
	if raw == "" {
		raw = redisVer
	}
	major, minor, patch, err := parseInMainVersionTuple(raw)
	if err != nil {
		t.Fatalf("parse server version %q: %v", raw, err)
	}
	return inMainServerVersion{valkey: true, major: major, minor: minor, patch: patch}
}

func requireInMainValkeyVersion(t *testing.T, v inMainServerVersion, minVer string) {
	t.Helper()
	if !v.valkey {
		t.Skip("server is not Valkey")
	}
	if !v.atLeast(t, minVer) {
		t.Skipf("requires Valkey >= %s, server is %s", minVer, v)
	}
}

func inMainTestKey(t *testing.T, prefix string) string {
	t.Helper()
	return prefix + ":" + strings.ReplaceAll(t.Name(), "/", ":") + ":" + strconv.FormatInt(time.Now().UnixNano(), 36)
}

func parseClientInfoField(info, key string) string {
	info = strings.TrimPrefix(strings.TrimSpace(info), "txt:")
	prefix := key + "="
	for _, tok := range strings.Fields(info) {
		if val, ok := strings.CutPrefix(tok, prefix); ok {
			return val
		}
	}
	return ""
}

func clientListHasID(list string, id int64) bool {
	list = strings.TrimPrefix(list, "txt:")
	needle := "id=" + strconv.FormatInt(id, 10)
	for _, line := range strings.Split(list, "\n") {
		for _, tok := range strings.Fields(line) {
			if tok == needle {
				return true
			}
		}
	}
	return false
}

func isValidHostPort(addr string) bool {
	host, port, err := net.SplitHostPort(addr)
	return err == nil && host != "" && port != ""
}

func lookupEnvAddr(t *testing.T, envKey string) (string, bool) {
	t.Helper()
	raw, ok := os.LookupEnv(envKey)
	if !ok {
		return "", false
	}
	addr := strings.TrimSpace(raw)
	if !isValidHostPort(addr) {
		t.Fatalf("%s=%q must be a valid host:port", envKey, raw)
	}
	return addr, true
}

func lookupEnvAddrs(t *testing.T, envKey string) ([]string, bool) {
	t.Helper()
	raw, ok := os.LookupEnv(envKey)
	if !ok {
		return nil, false
	}
	if strings.TrimSpace(raw) == "" {
		t.Fatalf("%s=%q must contain at least one host:port", envKey, raw)
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		addr := strings.TrimSpace(p)
		if !isValidHostPort(addr) {
			t.Fatalf("%s=%q contains empty or invalid host:port entry %q", envKey, raw, p)
		}
		out = append(out, addr)
	}
	return out, true
}

func lookupEnvExclusive(t *testing.T, envKey string, defaultVal bool) bool {
	t.Helper()
	raw, ok := os.LookupEnv(envKey)
	if !ok {
		return defaultVal
	}
	switch strings.TrimSpace(raw) {
	case "":
		return defaultVal
	case "0":
		return false
	case "1":
		return true
	default:
		t.Fatalf("%s=%q must be 0 or 1", envKey, raw)
		return false
	}
}

func serverTime(t *testing.T, ctx context.Context, c Client) time.Time {
	t.Helper()
	parts, err := c.Do(ctx, c.B().Time().Build()).AsStrSlice()
	if err != nil || len(parts) != 2 {
		t.Fatalf("TIME = %v, %v; want 2 elements", parts, err)
	}
	sec, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		t.Fatalf("TIME seconds %q: %v", parts[0], err)
	}
	usec, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		t.Fatalf("TIME microseconds %q: %v", parts[1], err)
	}
	return time.Unix(sec, usec*1000)
}

func infoKeyspaceHasKeys(info string) (bool, error) {
	for _, line := range strings.Split(info, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		dbName, rest, ok := strings.Cut(line, ":")
		if !ok || !strings.HasPrefix(dbName, "db") {
			continue
		}
		if _, err := strconv.Atoi(strings.TrimPrefix(dbName, "db")); err != nil {
			continue
		}
		foundKeys := false
		for _, field := range strings.Split(rest, ",") {
			if raw, ok := strings.CutPrefix(strings.TrimSpace(field), "keys="); ok {
				n, err := strconv.ParseInt(raw, 10, 64)
				if err != nil {
					return false, fmt.Errorf("parse %s %q: %w", dbName, field, err)
				}
				foundKeys = true
				if n > 0 {
					return true, nil
				}
			}
		}
		if !foundKeys {
			return false, fmt.Errorf("unexpected INFO keyspace line %q: missing keys=", line)
		}
	}
	return false, nil
}

func approxEqualFloat(got, want, tol float64) bool {
	return !math.IsNaN(got) && math.Abs(got-want) <= tol
}

func cleanupDeleteKeys(t *testing.T, ctx context.Context, c Client, keys ...string) {
	t.Helper()
	for _, k := range keys {
		if err := c.Do(ctx, c.B().Del().Key(k).Build()).Error(); err != nil {
			t.Errorf("cleanup DEL %s: %v", k, err)
		}
	}
}

func cleanupDeleteMulti(t *testing.T, ctx context.Context, c Client, keys []string) {
	t.Helper()
	if len(keys) == 0 {
		return
	}
	delCmds := make(Commands, len(keys))
	for i, k := range keys {
		delCmds[i] = c.B().Del().Key(k).Build()
	}
	for i, r := range c.DoMulti(ctx, delCmds...) {
		if err := r.Error(); err != nil {
			t.Errorf("cleanup DEL %s: %v", keys[i], err)
		}
	}
}

func waitPollInterval(ctx context.Context, d time.Duration) bool {
	if ctx.Err() != nil {
		return false
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func waitStandaloneReady(t *testing.T, addr string, timeout time.Duration) {
	t.Helper()
	var lastErr error
	deadline := time.Now().Add(timeout)
	pollCtx, cancelPoll := context.WithDeadline(context.Background(), deadline)
	defer cancelPoll()
	for {
		rem := time.Until(deadline)
		if rem <= 0 {
			break
		}
		probeTimeout := min(2*time.Second, rem)
		probe, err := NewClient(ClientOption{
			InitAddress:       []string{addr},
			ForceSingleClient: true,
			DisableCache:      true,
			Dialer:            net.Dialer{Timeout: probeTimeout, KeepAlive: -1},
			ConnWriteTimeout:  probeTimeout,
			PipelineMultiplex: 1,
		})
		if err != nil {
			if probe != nil {
				probe.Close()
			}
			lastErr = err
		} else {
			cmdRem := time.Until(deadline)
			if cmdRem <= 0 {
				probe.Close()
				lastErr = context.DeadlineExceeded
				break
			}
			cmdCtx, cancel := context.WithTimeout(pollCtx, min(2*time.Second, cmdRem))
			err = probe.Do(cmdCtx, probe.B().Ping().Build()).Error()
			cancel()
			probe.Close()
			if err == nil {
				return
			}
			lastErr = err
		}
		if !waitPollInterval(pollCtx, 200*time.Millisecond) {
			break
		}
	}
	t.Fatalf("standalone %s did not become ready within %s (last err=%v)", addr, timeout, lastErr)
}

func waitClusterReady(t *testing.T, addrs []string, requireAllSeeds bool, timeout time.Duration) {
	t.Helper()
	if len(addrs) == 0 {
		t.Fatalf("waitClusterReady: empty cluster addresses")
	}
	var lastSeed string
	var lastErr error
	var lastInfo string
	deadline := time.Now().Add(timeout)
	pollCtx, cancelPoll := context.WithDeadline(context.Background(), deadline)
	defer cancelPoll()
	for {
		allReady := true
		for _, seed := range addrs {
			rem := time.Until(deadline)
			if rem <= 0 {
				if lastSeed == "" {
					lastSeed, lastErr = seed, context.DeadlineExceeded
				}
				allReady = false
				break
			}
			probeTimeout := min(2*time.Second, rem)
			probe, err := NewClient(ClientOption{
				InitAddress:       []string{seed},
				ForceSingleClient: true,
				DisableCache:      true,
				Dialer:            net.Dialer{Timeout: probeTimeout, KeepAlive: -1},
				ConnWriteTimeout:  probeTimeout,
				PipelineMultiplex: 1,
			})
			if err != nil {
				if probe != nil {
					probe.Close()
				}
				lastSeed, lastErr, lastInfo = seed, err, ""
				allReady = false
				if requireAllSeeds {
					break
				}
				continue
			}
			cmdRem := time.Until(deadline)
			if cmdRem <= 0 {
				probe.Close()
				lastSeed, lastErr, lastInfo = seed, context.DeadlineExceeded, ""
				allReady = false
				break
			}
			cmdCtx, cancel := context.WithTimeout(pollCtx, min(2*time.Second, cmdRem))
			info, err := probe.Do(cmdCtx, probe.B().ClusterInfo().Build()).ToString()
			cancel()
			probe.Close()
			if err != nil {
				lastSeed, lastErr, lastInfo = seed, err, ""
				allReady = false
				if requireAllSeeds {
					break
				}
				continue
			}
			if !strings.Contains(info, "cluster_state:ok") || !strings.Contains(info, "cluster_slots_ok:16384") {
				lastSeed, lastErr, lastInfo = seed, nil, info
				allReady = false
				if requireAllSeeds {
					break
				}
				continue
			}
			if !requireAllSeeds {
				return
			}
		}
		if requireAllSeeds && allReady {
			return
		}
		if !waitPollInterval(pollCtx, 200*time.Millisecond) {
			break
		}
	}
	t.Fatalf("cluster %v did not become ready within %s (seed=%s last err=%v, last CLUSTER INFO=%q)", addrs, timeout, lastSeed, lastErr, lastInfo)
}

func TestValkeyInMainCommandsIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	defer ShouldNotLeak(SetupLeakDetection())

	envStandalone, hasStandalone := lookupEnvAddr(t, "VALKEY_ADDR")
	envCluster, hasCluster := lookupEnvAddrs(t, "VALKEY_CLUSTER_ADDRS")
	if hasStandalone || hasCluster {
		standaloneExclusive := lookupEnvExclusive(t, "VALKEY_STANDALONE_EXCLUSIVE", false)
		clusterExclusive := lookupEnvExclusive(t, "VALKEY_CLUSTER_EXCLUSIVE", false)
		runValkeyInMainCommandsIntegration(t, envStandalone, hasStandalone, envCluster, hasCluster, false, standaloneExclusive, clusterExclusive)
		return
	}

	standaloneExclusive := lookupEnvExclusive(t, "VALKEY_STANDALONE_EXCLUSIVE", true)
	clusterExclusive := lookupEnvExclusive(t, "VALKEY_CLUSTER_EXCLUSIVE", true)

	// Default docker-compose E2E runs both the 8.0 fixtures (retaining version-gate coverage)
	// and the 9.2 fixtures (valkey92 + clusterdb) so every 8.0-9.2 case executes live in CI.
	t.Run("valkey-8.0", func(t *testing.T) {
		runValkeyInMainCommandsIntegration(
			t,
			"127.0.0.1:6379",
			true,
			[]string{"127.0.0.1:7001", "127.0.0.1:7002", "127.0.0.1:7003"},
			true,
			true,
			standaloneExclusive,
			clusterExclusive,
		)
	})
	t.Run("valkey-9.2", func(t *testing.T) {
		runValkeyInMainCommandsIntegration(
			t,
			"127.0.0.1:6386",
			true,
			[]string{"127.0.0.1:7021", "127.0.0.1:7022", "127.0.0.1:7023"},
			true,
			true,
			standaloneExclusive,
			clusterExclusive,
		)
	})
}

func runValkeyInMainCommandsIntegration(t *testing.T, addr string, runStandalone bool, clusterAddrs []string, runCluster, requireAllClusterSeeds, standaloneExclusive, clusterExclusive bool) {
	ctx := context.Background()

	if runStandalone {
		runValkeyInMainStandaloneIntegration(t, ctx, addr, standaloneExclusive)
	}
	if runCluster {
		runValkeyInMainClusterIntegration(t, ctx, clusterAddrs, requireAllClusterSeeds, clusterExclusive)
	}
}

func runValkeyInMainStandaloneIntegration(t *testing.T, ctx context.Context, addr string, standaloneExclusive bool) {
	waitStandaloneReady(t, addr, 20*time.Second)

	client, err := NewClient(ClientOption{
		InitAddress:       []string{addr},
		ConnWriteTimeout:  180 * time.Second,
		PipelineMultiplex: 1,
		BlockingPoolSize:  10,
	})
	if err != nil {
		t.Fatalf("connect %s: %v", addr, err)
	}
	defer client.Close()

	v := detectInMainServerVersion(t, client)
	t.Logf("standalone server (%s): valkey=%v version=%s", addr, v.valkey, v)

	t.Run("8.0 CLIENT CAPA", func(t *testing.T) {
		requireInMainValkeyVersion(t, v, "8.0.0")
		dc, _ := client.Dedicate()
		defer dc.Close()
		if got, err := dc.Do(ctx, dc.B().ClientCapa().Capability("redirect").Build()).ToString(); err != nil || got != "OK" {
			t.Fatalf("CLIENT CAPA redirect = %q, %v; want OK", got, err)
		}
		if v.atLeast(t, "8.1.0") {
			info, err := dc.Do(ctx, dc.B().ClientInfo().Build()).ToString()
			if err != nil || !strings.Contains(parseClientInfoField(info, "capa"), "r") {
				t.Fatalf("CLIENT INFO after CLIENT CAPA redirect missing capa=r: %q (err=%v)", info, err)
			}
		}
	})

	t.Run("8.0 CLIENT KILL MAXAGE and TYPE PRIMARY", func(t *testing.T) {
		requireInMainValkeyVersion(t, v, "8.0.0")

		// Scoped TYPE PRIMARY and MAXAGE kill on a dedicated throwaway victim connection.
		victim, err := NewClient(ClientOption{
			InitAddress:       []string{addr},
			DisableCache:      true,
			PipelineMultiplex: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer victim.Close()

		vc, _ := victim.Dedicate()
		defer vc.Close()
		vid, err := vc.Do(ctx, vc.B().ClientId().Build()).AsInt64()
		if err != nil {
			t.Fatalf("victim CLIENT ID: %v", err)
		}

		// Scoped to the disposable normal victim so a replica fixture's primary link is never touched.
		if n, err := client.Do(ctx, client.B().ClientKill().Id(vid).TypePrimary().Build()).AsInt64(); err != nil || n != 0 {
			t.Fatalf("CLIENT KILL ID %d TYPE PRIMARY = %d, %v; want 0", vid, n, err)
		}

		// Fresh connection must not match MAXAGE 3600.
		if n, err := client.Do(ctx, client.B().ClientKill().Id(vid).Maxage(3600).Build()).AsInt64(); err != nil || n != 0 {
			t.Fatalf("CLIENT KILL ID %d MAXAGE 3600 = %d, %v; want 0", vid, n, err)
		}

		// Wait until connection age crosses 1 second (server ctime is whole seconds).
		var killed int64
		var pollErr error
		pollCtx, cancelPoll := context.WithDeadline(ctx, time.Now().Add(5*time.Second))
		defer cancelPoll()
		for {
			killed, pollErr = client.Do(pollCtx, client.B().ClientKill().Id(vid).Maxage(1).Build()).AsInt64()
			if pollErr != nil {
				if errors.Is(pollErr, context.DeadlineExceeded) {
					break
				}
				t.Fatalf("CLIENT KILL ID %d MAXAGE 1: %v", vid, pollErr)
			}
			if killed == 1 || !waitPollInterval(pollCtx, 150*time.Millisecond) {
				break
			}
		}
		if killed != 1 {
			t.Fatalf("CLIENT KILL ID %d MAXAGE 1 = %d (err=%v), want 1", vid, killed, pollErr)
		}
	})

	t.Run("8.0 SCRIPT SHOW", func(t *testing.T) {
		requireInMainValkeyVersion(t, v, "8.0.0")
		missingErr := client.Do(ctx, client.B().ScriptShow().Sha1(strings.Repeat("0", 40)).Build()).Error()
		if missingErr == nil || !strings.Contains(missingErr.Error(), "NOSCRIPT") {
			t.Fatalf("SCRIPT SHOW missing SHA: want NOSCRIPT, got %v", missingErr)
		}
		if !standaloneExclusive {
			t.Skip("skipping SCRIPT LOAD on non-exclusive server; set VALKEY_STANDALONE_EXCLUSIVE=1 for an exclusive server")
		}
		const body = "return 'valkey-go-script-show'"
		sha, err := client.Do(ctx, client.B().ScriptLoad().Script(body).Build()).ToString()
		if err != nil || len(sha) != 40 {
			t.Fatalf("SCRIPT LOAD = %q, %v", sha, err)
		}
		got, err := client.Do(ctx, client.B().ScriptShow().Sha1(sha).Build()).ToString()
		if err != nil || got != body {
			t.Fatalf("SCRIPT SHOW = %q, %v; want %q", got, err, body)
		}
	})

	t.Run("8.0 ZSCAN NOSCORES", func(t *testing.T) {
		requireInMainValkeyVersion(t, v, "8.0.0")
		k := inMainTestKey(t, "zscan")
		t.Cleanup(func() {
			cleanupDeleteKeys(t, ctx, client, k)
		})
		if err := client.Do(ctx, client.B().Zadd().Key(k).ScoreMember().
			ScoreMember(1.5, "m1").ScoreMember(2.5, "m2").ScoreMember(3.5, "m3").Build()).Error(); err != nil {
			t.Fatal(err)
		}
		var members []string
		for cursor := uint64(0); ; {
			se, err := client.Do(ctx, client.B().Zscan().Key(k).Cursor(cursor).Match("m*").Count(100).Noscores().Build()).AsScanEntry()
			if err != nil {
				t.Fatalf("ZSCAN NOSCORES: %v", err)
			}
			members = append(members, se.Elements...)
			cursor = se.Cursor
			if cursor == 0 {
				break
			}
		}
		slices.Sort(members)
		if !slices.Equal(members, []string{"m1", "m2", "m3"}) {
			t.Fatalf("ZSCAN NOSCORES = %v, want [m1 m2 m3]", members)
		}
	})

	t.Run("8.0 HSCAN NOVALUES", func(t *testing.T) {
		requireInMainValkeyVersion(t, v, "8.0.0")
		k := inMainTestKey(t, "hscan")
		t.Cleanup(func() {
			cleanupDeleteKeys(t, ctx, client, k)
		})
		if err := client.Do(ctx, client.B().Hset().Key(k).FieldValue().
			FieldValue("f1", "v1").FieldValue("f2", "v2").FieldValue("f3", "v3").Build()).Error(); err != nil {
			t.Fatal(err)
		}
		var fields []string
		for cursor := uint64(0); ; {
			se, err := client.Do(ctx, client.B().Hscan().Key(k).Cursor(cursor).Match("f*").Count(100).Novalues().Build()).AsScanEntry()
			if err != nil {
				t.Fatalf("HSCAN NOVALUES: %v", err)
			}
			fields = append(fields, se.Elements...)
			cursor = se.Cursor
			if cursor == 0 {
				break
			}
		}
		slices.Sort(fields)
		if !slices.Equal(fields, []string{"f1", "f2", "f3"}) {
			t.Fatalf("HSCAN NOVALUES = %v, want [f1 f2 f3]", fields)
		}
	})

	t.Run("8.1 CLIENT LIST filters USER ADDR LADDR SKIPME MAXAGE", func(t *testing.T) {
		requireInMainValkeyVersion(t, v, "8.1.0")
		dc, _ := client.Dedicate()
		defer dc.Close()

		info, err := dc.Do(ctx, dc.B().ClientInfo().Build()).ToString()
		if err != nil {
			t.Fatalf("CLIENT INFO: %v", err)
		}
		selfID, err := strconv.ParseInt(parseClientInfoField(info, "id"), 10, 64)
		if err != nil {
			t.Fatalf("parse client id from %q: %v", info, err)
		}
		selfAddr := parseClientInfoField(info, "addr")
		selfLaddr := parseClientInfoField(info, "laddr")
		selfUser := parseClientInfoField(info, "user")
		if selfAddr == "" || selfLaddr == "" || selfUser == "" {
			t.Fatalf("CLIENT INFO missing required fields (addr=%q laddr=%q user=%q) in %q", selfAddr, selfLaddr, selfUser, info)
		}

		cases := []struct {
			name string
			cmd  Completed
			want bool
		}{
			{"USER match", dc.B().ClientList().User(selfUser).Build(), true},
			{"ADDR match", dc.B().ClientList().Addr(selfAddr).Build(), true},
			{"ADDR mismatch", dc.B().ClientList().Addr("0.0.0.0:0").Build(), false},
			{"LADDR match", dc.B().ClientList().Laddr(selfLaddr).Build(), true},
			{"LADDR mismatch", dc.B().ClientList().Laddr("0.0.0.0:0").Build(), false},
			{"SKIPME YES", dc.B().ClientList().SkipmeYes().Build(), false},
			{"SKIPME NO", dc.B().ClientList().SkipmeNo().Build(), true},
			{"MAXAGE 3600", dc.B().ClientList().Addr(selfAddr).Maxage(3600).Build(), false},
		}
		if standaloneExclusive {
			// Valkey validates USER against existing ACL users; create a temporary disabled user for the nonmatching case.
			otherUser := "testuser-" + strconv.FormatInt(time.Now().UnixNano(), 36)
			// Register cleanup before ACL SETUSER so deletion is still attempted if the reply is lost after write.
			t.Cleanup(func() {
				if err := client.Do(ctx, client.B().AclDeluser().Username(otherUser).Build()).Error(); err != nil {
					t.Errorf("cleanup ACL DELUSER %s: %v", otherUser, err)
				}
			})
			if err := dc.Do(ctx, dc.B().AclSetuser().Username(otherUser).Rule("off").Build()).Error(); err != nil {
				t.Fatalf("ACL SETUSER %s: %v", otherUser, err)
			}
			cases = append(cases, struct {
				name string
				cmd  Completed
				want bool
			}{"USER mismatch", dc.B().ClientList().User(otherUser).Build(), false})
		} else {
			t.Log("skipping ACL SETUSER / USER mismatch on non-exclusive server; set VALKEY_STANDALONE_EXCLUSIVE=1 for an exclusive server")
		}

		for _, tc := range cases {
			list, err := dc.Do(ctx, tc.cmd).ToString()
			if err != nil {
				t.Fatalf("CLIENT LIST %s: %v", tc.name, err)
			}
			if got := clientListHasID(list, selfID); got != tc.want {
				t.Fatalf("CLIENT LIST %s: contains self id=%d is %v, want %v", tc.name, selfID, got, tc.want)
			}
		}

		// Wait until connection age crosses 1s and verify MAXAGE 1 matches self.
		matched := false
		var pollErr error
		pollCtx, cancelPoll := context.WithDeadline(ctx, time.Now().Add(5*time.Second))
		defer cancelPoll()
		for {
			var list string
			list, pollErr = dc.Do(pollCtx, dc.B().ClientList().Addr(selfAddr).Maxage(1).Build()).ToString()
			if pollErr != nil {
				if errors.Is(pollErr, context.DeadlineExceeded) {
					break
				}
				t.Fatalf("CLIENT LIST MAXAGE 1: %v", pollErr)
			}
			if clientListHasID(list, selfID) {
				matched = true
				break
			}
			if !waitPollInterval(pollCtx, 150*time.Millisecond) {
				break
			}
		}
		if !matched {
			t.Fatalf("CLIENT LIST ADDR %s MAXAGE 1 did not match self id=%d (err=%v)", selfAddr, selfID, pollErr)
		}
	})

	t.Run("8.1 SET IFEQ", func(t *testing.T) {
		requireInMainValkeyVersion(t, v, "8.1.0")
		k := inMainTestKey(t, "setifeq")
		t.Cleanup(func() {
			cleanupDeleteKeys(t, ctx, client, k)
		})
		if err := client.Do(ctx, client.B().Set().Key(k).Value("a").Ifeq("x").Build()).Error(); !IsValkeyNil(err) {
			t.Fatalf("SET IFEQ missing key: want Nil, got %v", err)
		}
		if ex, err := client.Do(ctx, client.B().Exists().Key(k).Build()).AsInt64(); err != nil || ex != 0 {
			t.Fatalf("EXISTS after rejected SET IFEQ missing key = %d, %v; want 0", ex, err)
		}
		if err := client.Do(ctx, client.B().Set().Key(k).Value("a").Build()).Error(); err != nil {
			t.Fatal(err)
		}
		if err := client.Do(ctx, client.B().Set().Key(k).Value("b").Ifeq("wrong").Build()).Error(); !IsValkeyNil(err) {
			t.Fatalf("SET IFEQ mismatch: want Nil, got %v", err)
		}
		if err := client.Do(ctx, client.B().Set().Key(k).Value("b").Ifeq("a").Build()).Error(); err != nil {
			t.Fatalf("SET IFEQ match: %v", err)
		}
		if prev, err := client.Do(ctx, client.B().Set().Key(k).Value("c").Ifeq("b").Get().Build()).ToString(); err != nil || prev != "b" {
			t.Fatalf("SET IFEQ GET = %q, %v; want b", prev, err)
		}
		if got, err := client.Do(ctx, client.B().Get().Key(k).Build()).ToString(); err != nil || got != "c" {
			t.Fatalf("GET = %q, %v; want c", got, err)
		}
	})

	t.Run("9.0 CLIENT LIST and KILL filters NAME IDLE FLAGS LIB-NAME LIB-VER DB CAPA IP NOT-*", func(t *testing.T) {
		requireInMainValkeyVersion(t, v, "9.0.0")
		targetName := inMainTestKey(t, "target")
		target, err := NewClient(ClientOption{
			InitAddress:       []string{addr},
			SelectDB:          1,
			DisableCache:      true,
			PipelineMultiplex: 1,
			Dialer:            net.Dialer{KeepAlive: -1}, // disable 1s backgroundPing so tc stays idle for IDLE 1
		})
		if err != nil {
			t.Fatal(err)
		}
		defer target.Close()

		tc, _ := target.Dedicate()
		defer tc.Close()
		// Name only this dedicated socket so CLIENT LIST/KILL NAME matches exactly one connection.
		if err := tc.Do(ctx, tc.B().ClientSetname().ConnectionName(targetName).Build()).Error(); err != nil {
			t.Fatalf("target CLIENT SETNAME: %v", err)
		}
		if err := tc.Do(ctx, tc.B().ClientCapa().Capability("redirect").Build()).Error(); err != nil {
			t.Fatalf("target CLIENT CAPA redirect: %v", err)
		}
		info, err := tc.Do(ctx, tc.B().ClientInfo().Build()).ToString()
		if err != nil {
			t.Fatalf("target CLIENT INFO: %v", err)
		}
		tid, err := strconv.ParseInt(parseClientInfoField(info, "id"), 10, 64)
		if err != nil {
			t.Fatalf("parse target id: %v", err)
		}
		tAddr := parseClientInfoField(info, "addr")
		tLaddr := parseClientInfoField(info, "laddr")
		tUser := parseClientInfoField(info, "user")
		tLibName := parseClientInfoField(info, "lib-name")
		tLibVer := parseClientInfoField(info, "lib-ver")
		if tAddr == "" || tLaddr == "" || tUser == "" || tLibName == "" || tLibVer == "" {
			t.Fatalf("target CLIENT INFO missing required fields (addr=%q laddr=%q user=%q lib-name=%q lib-ver=%q) in %q", tAddr, tLaddr, tUser, tLibName, tLibVer, info)
		}
		tIP, _, err := net.SplitHostPort(tAddr)
		if err != nil || tIP == "" {
			t.Fatalf("parse target IP from addr %q: %v", tAddr, err)
		}
		otherIP := "192.0.2.1"
		if tIP == otherIP {
			otherIP = "198.51.100.1"
		}

		// Second disposable connection with a different name, DB 0, and no CAPA redirect
		// to prove NAME and CAPA filters exclude nonmatching connections.
		otherName := inMainTestKey(t, "other")
		otherClient, err := NewClient(ClientOption{
			InitAddress:       []string{addr},
			SelectDB:          0,
			DisableCache:      true,
			PipelineMultiplex: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer otherClient.Close()
		oc, _ := otherClient.Dedicate()
		defer oc.Close()
		if err := oc.Do(ctx, oc.B().ClientSetname().ConnectionName(otherName).Build()).Error(); err != nil {
			t.Fatalf("other CLIENT SETNAME: %v", err)
		}
		otherID, err := oc.Do(ctx, oc.B().ClientId().Build()).AsInt64()
		if err != nil {
			t.Fatalf("other CLIENT ID: %v", err)
		}

		// Verify NAME matches target and excludes the separately named connection.
		nameList, err := client.Do(ctx, client.B().ClientList().Name(targetName).Build()).ToString()
		if err != nil {
			t.Fatalf("CLIENT LIST NAME: %v", err)
		}
		if !clientListHasID(nameList, tid) || clientListHasID(nameList, otherID) {
			t.Fatalf("CLIENT LIST NAME %s: has target=%v has other=%v; want true, false", targetName, clientListHasID(nameList, tid), clientListHasID(nameList, otherID))
		}

		// Verify CAPA r excludes a connection without redirect capability, and NOT-CAPA r includes it.
		otherCapaList, err := client.Do(ctx, client.B().ClientList().Name(otherName).Capa("r").Build()).ToString()
		if err != nil {
			t.Fatalf("CLIENT LIST other CAPA r: %v", err)
		}
		if clientListHasID(otherCapaList, otherID) {
			t.Fatalf("CLIENT LIST NAME %s CAPA r unexpectedly matched non-redirect connection id=%d", otherName, otherID)
		}
		otherNotCapaList, err := client.Do(ctx, client.B().ClientList().Name(otherName).NotCapa("r").Build()).ToString()
		if err != nil {
			t.Fatalf("CLIENT LIST other NOT-CAPA r: %v", err)
		}
		if !clientListHasID(otherNotCapaList, otherID) {
			t.Fatalf("CLIENT LIST NAME %s NOT-CAPA r did not match non-redirect connection id=%d", otherName, otherID)
		}

		listCases := []struct {
			name string
			cmd  Completed
			want bool
		}{
			{"NAME", client.B().ClientList().Name(targetName).Build(), true},
			{"NOT-NAME exclude", client.B().ClientList().NotName(targetName).Build(), false},
			{"NOT-NAME match", client.B().ClientList().NotName(otherName).Build(), true},
			{"DB 1 match", client.B().ClientList().Name(targetName).Db(1).Build(), true},
			{"DB 0 mismatch", client.B().ClientList().Name(targetName).Db(0).Build(), false},
			{"NOT-DB 1 exclude", client.B().ClientList().Name(targetName).NotDb(1).Build(), false},
			{"NOT-DB 0 match", client.B().ClientList().Name(targetName).NotDb(0).Build(), true},
			{"CAPA r match", client.B().ClientList().Name(targetName).Capa("r").Build(), true},
			{"NOT-CAPA r exclude", client.B().ClientList().Name(targetName).NotCapa("r").Build(), false},
			{"IP match", client.B().ClientList().Name(targetName).Ip(tIP).Build(), true},
			{"IP mismatch", client.B().ClientList().Name(targetName).Ip(otherIP).Build(), false},
			{"NOT-IP exclude", client.B().ClientList().Name(targetName).NotIp(tIP).Build(), false},
			{"NOT-IP match", client.B().ClientList().Name(targetName).NotIp(otherIP).Build(), true},
			{"FLAGS N match", client.B().ClientList().Name(targetName).Flags("N").Build(), true},
			{"FLAGS P mismatch", client.B().ClientList().Name(targetName).Flags("P").Build(), false},
			{"NOT-FLAGS N exclude", client.B().ClientList().Name(targetName).NotFlags("N").Build(), false},
			{"NOT-FLAGS P match", client.B().ClientList().Name(targetName).NotFlags("P").Build(), true},
			{"LIB-NAME match", client.B().ClientList().Name(targetName).LibName(tLibName).Build(), true},
			{"LIB-NAME mismatch", client.B().ClientList().Name(targetName).LibName(tLibName + "-other").Build(), false},
			{"NOT-LIB-NAME exclude", client.B().ClientList().Name(targetName).NotLibName(tLibName).Build(), false},
			{"NOT-LIB-NAME match", client.B().ClientList().Name(targetName).NotLibName(tLibName + "-other").Build(), true},
			{"LIB-VER match", client.B().ClientList().Name(targetName).LibVer(tLibVer).Build(), true},
			{"LIB-VER mismatch", client.B().ClientList().Name(targetName).LibVer(tLibVer + "-other").Build(), false},
			{"NOT-LIB-VER exclude", client.B().ClientList().Name(targetName).NotLibVer(tLibVer).Build(), false},
			{"NOT-LIB-VER match", client.B().ClientList().Name(targetName).NotLibVer(tLibVer + "-other").Build(), true},
			{"IDLE 3600 mismatch", client.B().ClientList().Name(targetName).Idle(3600).Build(), false},
			{"NOT-ID exclude", client.B().ClientList().Name(targetName).NotId().NotClientId(tid).Build(), false},
			{"NOT-ID match", client.B().ClientList().Name(targetName).NotId().NotClientId(otherID).Build(), true},
			{"NOT-ADDR exclude", client.B().ClientList().Name(targetName).NotAddr(tAddr).Build(), false},
			{"NOT-ADDR match", client.B().ClientList().Name(targetName).NotAddr("0.0.0.0:0").Build(), true},
			{"NOT-LADDR exclude", client.B().ClientList().Name(targetName).NotLaddr(tLaddr).Build(), false},
			{"NOT-LADDR match", client.B().ClientList().Name(targetName).NotLaddr("0.0.0.0:0").Build(), true},
			{"NOT-USER exclude", client.B().ClientList().Name(targetName).NotUser(tUser).Build(), false},
			{"NOT-TYPE normal exclude", client.B().ClientList().Name(targetName).NotTypeNormal().Build(), false},
			{"NOT-TYPE pubsub match", client.B().ClientList().Name(targetName).NotTypePubsub().Build(), true},
		}
		if standaloneExclusive {
			otherUser := "testnotuser-" + strconv.FormatInt(time.Now().UnixNano(), 36)
			t.Cleanup(func() {
				if err := client.Do(ctx, client.B().AclDeluser().Username(otherUser).Build()).Error(); err != nil {
					t.Errorf("cleanup ACL DELUSER %s: %v", otherUser, err)
				}
			})
			if err := client.Do(ctx, client.B().AclSetuser().Username(otherUser).Rule("off").Build()).Error(); err != nil {
				t.Fatalf("ACL SETUSER %s: %v", otherUser, err)
			}
			listCases = append(listCases, struct {
				name string
				cmd  Completed
				want bool
			}{"NOT-USER match", client.B().ClientList().Name(targetName).NotUser(otherUser).Build(), true})
		} else {
			t.Log("skipping ACL SETUSER / NOT-USER match on non-exclusive server; set VALKEY_STANDALONE_EXCLUSIVE=1 for an exclusive server")
		}

		for _, c := range listCases {
			list, err := client.Do(ctx, c.cmd).ToString()
			if err != nil {
				t.Fatalf("CLIENT LIST %s: %v", c.name, err)
			}
			if got := clientListHasID(list, tid); got != c.want {
				t.Fatalf("CLIENT LIST %s: contains target id=%d is %v, want %v", c.name, tid, got, c.want)
			}
		}

		// Positive IDLE threshold: target socket has been untouched since CLIENT INFO, so IDLE 1 must eventually match.
		idleMatched := false
		var idleErr error
		pollCtx, cancelPoll := context.WithDeadline(ctx, time.Now().Add(5*time.Second))
		defer cancelPoll()
		for {
			var list string
			list, idleErr = client.Do(pollCtx, client.B().ClientList().Name(targetName).Idle(1).Build()).ToString()
			if idleErr != nil {
				if errors.Is(idleErr, context.DeadlineExceeded) {
					break
				}
				t.Fatalf("CLIENT LIST IDLE 1: %v", idleErr)
			}
			if clientListHasID(list, tid) {
				idleMatched = true
				break
			}
			if !waitPollInterval(pollCtx, 150*time.Millisecond) {
				break
			}
		}
		if !idleMatched {
			t.Fatalf("CLIENT LIST NAME %s IDLE 1 did not match idle target id=%d within 5s (err=%v)", targetName, tid, idleErr)
		}

		// CLIENT KILL with 9.0 filters: vary each filter one at a time and require 0 matches before the final matching kill.
		for _, kc := range []struct {
			name string
			cmd  Completed
		}{
			{"NOT-DB 1", client.B().ClientKill().Name(targetName).NotDb(1).Build()},
			{"NOT-CAPA r", client.B().ClientKill().Name(targetName).NotCapa("r").Build()},
			{"DB 0 mismatch", client.B().ClientKill().Name(targetName).Flags("N").LibName(tLibName).LibVer(tLibVer).Db(0).Capa("r").Ip(tIP).NotTypePubsub().Build()},
			{"FLAGS P mismatch", client.B().ClientKill().Name(targetName).Flags("P").LibName(tLibName).LibVer(tLibVer).Db(1).Capa("r").Ip(tIP).NotTypePubsub().Build()},
			{"LIB-NAME mismatch", client.B().ClientKill().Name(targetName).Flags("N").LibName(tLibName + "-other").LibVer(tLibVer).Db(1).Capa("r").Ip(tIP).NotTypePubsub().Build()},
			{"LIB-VER mismatch", client.B().ClientKill().Name(targetName).Flags("N").LibName(tLibName).LibVer(tLibVer + "-other").Db(1).Capa("r").Ip(tIP).NotTypePubsub().Build()},
			{"IP mismatch", client.B().ClientKill().Name(targetName).Flags("N").LibName(tLibName).LibVer(tLibVer).Db(1).Capa("r").Ip(otherIP).NotTypePubsub().Build()},
			{"CAPA r mismatch on other", client.B().ClientKill().Name(otherName).Capa("r").Build()},
		} {
			if n, err := client.Do(ctx, kc.cmd).AsInt64(); err != nil || n != 0 {
				t.Fatalf("CLIENT KILL %s = %d, %v; want 0", kc.name, n, err)
			}
		}
		if n, err := client.Do(ctx, client.B().ClientKill().Name(targetName).Flags("N").LibName(tLibName).LibVer(tLibVer).Db(1).Capa("r").Ip(tIP).NotTypePubsub().Build()).AsInt64(); err != nil || n != 1 {
			t.Fatalf("CLIENT KILL 9.0 filters = %d, %v; want 1", n, err)
		}
		postKillTarget, err := client.Do(ctx, client.B().ClientList().Name(targetName).Build()).ToString()
		if err != nil {
			t.Fatalf("post-kill CLIENT LIST target: %v", err)
		}
		if clientListHasID(postKillTarget, tid) {
			t.Fatalf("target id=%d still present in CLIENT LIST after CLIENT KILL", tid)
		}
		postKillOther, err := client.Do(ctx, client.B().ClientList().Name(otherName).Build()).ToString()
		if err != nil {
			t.Fatalf("post-kill CLIENT LIST other: %v", err)
		}
		if !clientListHasID(postKillOther, otherID) {
			t.Fatalf("other id=%d unexpectedly missing from CLIENT LIST after killing target", otherID)
		}
	})

	t.Run("9.0 DELIFEQ", func(t *testing.T) {
		requireInMainValkeyVersion(t, v, "9.0.0")
		k := inMainTestKey(t, "delifeq")
		t.Cleanup(func() {
			cleanupDeleteKeys(t, ctx, client, k)
		})
		if n, err := client.Do(ctx, client.B().Delifeq().Key(k).Value("tok").Build()).AsInt64(); err != nil || n != 0 {
			t.Fatalf("DELIFEQ missing = %d, %v; want 0", n, err)
		}
		if err := client.Do(ctx, client.B().Set().Key(k).Value("tok").Build()).Error(); err != nil {
			t.Fatal(err)
		}
		if n, err := client.Do(ctx, client.B().Delifeq().Key(k).Value("other").Build()).AsInt64(); err != nil || n != 0 {
			t.Fatalf("DELIFEQ mismatch = %d, %v; want 0", n, err)
		}
		if n, err := client.Do(ctx, client.B().Delifeq().Key(k).Value("tok").Build()).AsInt64(); err != nil || n != 1 {
			t.Fatalf("DELIFEQ match = %d, %v; want 1", n, err)
		}
		if ex, err := client.Do(ctx, client.B().Exists().Key(k).Build()).AsInt64(); err != nil || ex != 0 {
			t.Fatalf("key should be deleted after DELIFEQ: exists=%d err=%v", ex, err)
		}
	})

	t.Run("9.0 HGETEX HSETEX FNX/FXX HPERSIST HPEXPIRE HEXPIREAT HPEXPIREAT", func(t *testing.T) {
		requireInMainValkeyVersion(t, v, "9.0.0")
		k := inMainTestKey(t, "hash")
		t.Cleanup(func() {
			cleanupDeleteKeys(t, ctx, client, k)
		})

		// HSETEX FNX / FXX / KEEPTTL.
		if n, err := client.Do(ctx, client.B().Hsetex().Key(k).Fnx().Ex(120).Fields().Numfields(1).FieldValue().FieldValue("f1", "v1").Build()).AsInt64(); err != nil || n != 1 {
			t.Fatalf("HSETEX FNX new field = %d, %v; want 1", n, err)
		}
		if n, err := client.Do(ctx, client.B().Hsetex().Key(k).Fnx().Fields().Numfields(1).FieldValue().FieldValue("f1", "v2").Build()).AsInt64(); err != nil || n != 0 {
			t.Fatalf("HSETEX FNX existing field = %d, %v; want 0", n, err)
		}
		if got, err := client.Do(ctx, client.B().Hget().Key(k).Field("f1").Build()).ToString(); err != nil || got != "v1" {
			t.Fatalf("HGET f1 after rejected HSETEX FNX = %q, %v; want v1", got, err)
		}
		if n, err := client.Do(ctx, client.B().Hsetex().Key(k).Fxx().Fields().Numfields(1).FieldValue().FieldValue("missing", "v").Build()).AsInt64(); err != nil || n != 0 {
			t.Fatalf("HSETEX FXX missing field = %d, %v; want 0", n, err)
		}
		if ex, err := client.Do(ctx, client.B().Hexists().Key(k).Field("missing").Build()).AsInt64(); err != nil || ex != 0 {
			t.Fatalf("HEXISTS missing after rejected HSETEX FXX = %d, %v; want 0", ex, err)
		}
		beforeKeepTTL, err := client.Do(ctx, client.B().Hpexpiretime().Key(k).Fields().Numfields(1).Field("f1").Build()).AsIntSlice()
		if err != nil || len(beforeKeepTTL) != 1 || beforeKeepTTL[0] <= 0 {
			t.Fatalf("HPEXPIRETIME before HSETEX FXX KEEPTTL = %v, %v; want positive timestamp", beforeKeepTTL, err)
		}
		if n, err := client.Do(ctx, client.B().Hsetex().Key(k).Fxx().Keepttl().Fields().Numfields(1).FieldValue().FieldValue("f1", "v1b").Build()).AsInt64(); err != nil || n != 1 {
			t.Fatalf("HSETEX FXX KEEPTTL = %d, %v; want 1", n, err)
		}
		if afterKeepTTL, err := client.Do(ctx, client.B().Hpexpiretime().Key(k).Fields().Numfields(1).Field("f1").Build()).AsIntSlice(); err != nil || !slices.Equal(afterKeepTTL, beforeKeepTTL) {
			t.Fatalf("HPEXPIRETIME after HSETEX FXX KEEPTTL = %v, %v; want %v", afterKeepTTL, err, beforeKeepTTL)
		}

		// HGETEX EX and PERSIST.
		vals, err := client.Do(ctx, client.B().Hgetex().Key(k).Ex(240).Fields().Numfields(1).Field("f1").Build()).AsStrSlice()
		if err != nil || !slices.Equal(vals, []string{"v1b"}) {
			t.Fatalf("HGETEX EX = %v, %v; want [v1b]", vals, err)
		}
		if ttl, err := client.Do(ctx, client.B().Httl().Key(k).Fields().Numfields(1).Field("f1").Build()).AsIntSlice(); err != nil || len(ttl) != 1 || ttl[0] <= 120 || ttl[0] > 240 {
			t.Fatalf("HTTL after HGETEX EX 240 = %v, %v; want in (120, 240]", ttl, err)
		}
		if vals, err := client.Do(ctx, client.B().Hgetex().Key(k).Persist().Fields().Numfields(1).Field("f1").Build()).AsStrSlice(); err != nil || !slices.Equal(vals, []string{"v1b"}) {
			t.Fatalf("HGETEX PERSIST = %v, %v; want [v1b]", vals, err)
		}
		if ttl, err := client.Do(ctx, client.B().Httl().Key(k).Fields().Numfields(1).Field("f1").Build()).AsIntSlice(); err != nil || !slices.Equal(ttl, []int64{-1}) {
			t.Fatalf("HTTL after HGETEX PERSIST = %v, %v; want [-1]", ttl, err)
		}

		// HPEXPIRE + HPERSIST.
		if res, err := client.Do(ctx, client.B().Hpexpire().Key(k).Milliseconds(60000).Nx().Fields().Numfields(1).Field("f1").Build()).AsIntSlice(); err != nil || !slices.Equal(res, []int64{1}) {
			t.Fatalf("HPEXPIRE NX = %v, %v; want [1]", res, err)
		}
		if pttl, err := client.Do(ctx, client.B().Hpttl().Key(k).Fields().Numfields(1).Field("f1").Build()).AsIntSlice(); err != nil || len(pttl) != 1 || pttl[0] <= 0 || pttl[0] > 60000 {
			t.Fatalf("HPTTL after HPEXPIRE 60000 NX = %v, %v; want in (0, 60000]", pttl, err)
		}
		if res, err := client.Do(ctx, client.B().Hpexpire().Key(k).Milliseconds(60000).Nx().Fields().Numfields(1).Field("f1").Build()).AsIntSlice(); err != nil || !slices.Equal(res, []int64{0}) {
			t.Fatalf("HPEXPIRE NX repeat = %v, %v; want [0]", res, err)
		}
		if res, err := client.Do(ctx, client.B().Hpersist().Key(k).Fields().Numfields(2).Field("f1", "nope").Build()).AsIntSlice(); err != nil || !slices.Equal(res, []int64{1, -2}) {
			t.Fatalf("HPERSIST = %v, %v; want [1 -2]", res, err)
		}
		if res, err := client.Do(ctx, client.B().Hpersist().Key(k).Fields().Numfields(1).Field("f1").Build()).AsIntSlice(); err != nil || !slices.Equal(res, []int64{-1}) {
			t.Fatalf("HPERSIST already persistent = %v, %v; want [-1]", res, err)
		}

		// HEXPIREAT + HPEXPIREAT (anchored to server TIME so external clock skew never causes false failures).
		srvNow := serverTime(t, ctx, client)
		ts := srvNow.Add(5 * time.Minute).Unix()
		if res, err := client.Do(ctx, client.B().Hexpireat().Key(k).UnixTimeSeconds(ts).Fields().Numfields(1).Field("f1").Build()).AsIntSlice(); err != nil || !slices.Equal(res, []int64{1}) {
			t.Fatalf("HEXPIREAT = %v, %v; want [1]", res, err)
		}
		if got, err := client.Do(ctx, client.B().Hexpiretime().Key(k).Fields().Numfields(1).Field("f1").Build()).AsIntSlice(); err != nil || !slices.Equal(got, []int64{ts}) {
			t.Fatalf("HEXPIRETIME = %v, %v; want [%d]", got, err, ts)
		}
		tsMs := srvNow.Add(10 * time.Minute).UnixMilli()
		if res, err := client.Do(ctx, client.B().Hpexpireat().Key(k).UnixTimeMilliseconds(tsMs).Fields().Numfields(1).Field("f1").Build()).AsIntSlice(); err != nil || !slices.Equal(res, []int64{1}) {
			t.Fatalf("HPEXPIREAT = %v, %v; want [1]", res, err)
		}
		if got, err := client.Do(ctx, client.B().Hpexpiretime().Key(k).Fields().Numfields(1).Field("f1").Build()).AsIntSlice(); err != nil || !slices.Equal(got, []int64{tsMs}) {
			t.Fatalf("HPEXPIRETIME = %v, %v; want [%d]", got, err, tsMs)
		}
	})

	t.Run("9.1 HGETDEL and MSETEX", func(t *testing.T) {
		requireInMainValkeyVersion(t, v, "9.1.0")
		k := inMainTestKey(t, "hgetdel")
		m1, m2, mMissing := k+":m1", k+":m2", k+":missing"
		t.Cleanup(func() {
			cleanupDeleteKeys(t, ctx, client, k, m1, m2, mMissing)
		})

		if err := client.Do(ctx, client.B().Hset().Key(k).FieldValue().FieldValue("f1", "v1").FieldValue("f2", "v2").Build()).Error(); err != nil {
			t.Fatal(err)
		}
		arr, err := client.Do(ctx, client.B().Hgetdel().Key(k).Fields().Numfields(2).Field("f1", "absent").Build()).ToArray()
		if err != nil || len(arr) != 2 {
			t.Fatalf("HGETDEL = len(%d), %v; want 2", len(arr), err)
		}
		if s, err := arr[0].ToString(); err != nil || s != "v1" || !arr[1].IsNil() {
			t.Fatalf("HGETDEL values = (%q, err=%v, nil=%v), want (v1, nil, true)", s, err, arr[1].IsNil())
		}
		if got, err := client.Do(ctx, client.B().Hgetdel().Key(k).Fields().Numfields(1).Field("f2").Build()).AsStrSlice(); err != nil || !slices.Equal(got, []string{"v2"}) {
			t.Fatalf("HGETDEL last field = %v, %v; want [v2]", got, err)
		}
		if ex, err := client.Do(ctx, client.B().Exists().Key(k).Build()).AsInt64(); err != nil || ex != 0 {
			t.Fatalf("HGETDEL of last field must delete hash key: exists=%d err=%v", ex, err)
		}

		// MSETEX NX / XX / EX / PX.
		if n, err := client.Do(ctx, client.B().Msetex().Numkeys(2).KeyValue().KeyValue(m1, "a").KeyValue(m2, "b").Nx().ExSeconds(120).Build()).AsInt64(); err != nil || n != 1 {
			t.Fatalf("MSETEX NX EX = %d, %v; want 1", n, err)
		}
		// Immediately check initial values and TTLs before any later write can hide them.
		for mk, want := range map[string]string{m1: "a", m2: "b"} {
			if got, err := client.Do(ctx, client.B().Get().Key(mk).Build()).ToString(); err != nil || got != want {
				t.Fatalf("GET %s after MSETEX NX EX = %q, %v; want %s", mk, got, err, want)
			}
			if ttl, err := client.Do(ctx, client.B().Ttl().Key(mk).Build()).AsInt64(); err != nil || ttl <= 0 || ttl > 120 {
				t.Fatalf("TTL %s after MSETEX NX EX = %d, %v; want (0, 120]", mk, ttl, err)
			}
		}
		// Rejected NX must leave both values and expirations unchanged.
		if n, err := client.Do(ctx, client.B().Msetex().Numkeys(2).KeyValue().KeyValue(m1, "c").KeyValue(m2, "d").Nx().Build()).AsInt64(); err != nil || n != 0 {
			t.Fatalf("MSETEX NX existing = %d, %v; want 0", n, err)
		}
		for mk, want := range map[string]string{m1: "a", m2: "b"} {
			if got, err := client.Do(ctx, client.B().Get().Key(mk).Build()).ToString(); err != nil || got != want {
				t.Fatalf("GET %s after rejected MSETEX NX = %q, %v; want %s", mk, got, err, want)
			}
			if ttl, err := client.Do(ctx, client.B().Ttl().Key(mk).Build()).AsInt64(); err != nil || ttl <= 0 || ttl > 120 {
				t.Fatalf("TTL %s after rejected MSETEX NX = %d, %v; want (0, 120]", mk, ttl, err)
			}
		}
		// XX with one existing and one missing key must reject and leave both untouched.
		if n, err := client.Do(ctx, client.B().Msetex().Numkeys(2).KeyValue().KeyValue(m1, "x").KeyValue(mMissing, "y").Xx().ExSeconds(300).Build()).AsInt64(); err != nil || n != 0 {
			t.Fatalf("MSETEX XX partial missing = %d, %v; want 0", n, err)
		}
		if got, err := client.Do(ctx, client.B().Get().Key(m1).Build()).ToString(); err != nil || got != "a" {
			t.Fatalf("GET m1 after rejected MSETEX XX = %q, %v; want a", got, err)
		}
		if ttl, err := client.Do(ctx, client.B().Ttl().Key(m1).Build()).AsInt64(); err != nil || ttl <= 0 || ttl > 120 {
			t.Fatalf("TTL m1 after rejected MSETEX XX EX 300 = %d, %v; want in (0, 120]", ttl, err)
		}
		if ex, err := client.Do(ctx, client.B().Exists().Key(mMissing).Build()).AsInt64(); err != nil || ex != 0 {
			t.Fatalf("mMissing after rejected MSETEX XX exists = %d, %v; want 0", ex, err)
		}
		// XX PX updates both keys and sets millisecond expiration on both.
		if n, err := client.Do(ctx, client.B().Msetex().Numkeys(2).KeyValue().KeyValue(m1, "c").KeyValue(m2, "d").Xx().PxMilliseconds(60000).Build()).AsInt64(); err != nil || n != 1 {
			t.Fatalf("MSETEX XX PX = %d, %v; want 1", n, err)
		}
		for mk, want := range map[string]string{m1: "c", m2: "d"} {
			if got, err := client.Do(ctx, client.B().Get().Key(mk).Build()).ToString(); err != nil || got != want {
				t.Fatalf("GET %s after MSETEX XX PX = %q, %v; want %s", mk, got, err, want)
			}
			if pttl, err := client.Do(ctx, client.B().Pttl().Key(mk).Build()).AsInt64(); err != nil || pttl <= 0 || pttl > 60000 {
				t.Fatalf("PTTL %s after MSETEX XX PX = %d, %v; want (0, 60000]", mk, pttl, err)
			}
		}
	})

	t.Run("9.2 DELEX and SET IFNE", func(t *testing.T) {
		requireInMainValkeyVersion(t, v, "9.2.0")
		k := inMainTestKey(t, "delex")
		t.Cleanup(func() {
			cleanupDeleteKeys(t, ctx, client, k)
		})

		// SET IFNE on missing key succeeds.
		if err := client.Do(ctx, client.B().Set().Key(k).Value("v1").Ifne("v1").Build()).Error(); err != nil {
			t.Fatalf("SET IFNE missing key: %v", err)
		}
		// SET IFNE when equal returns Nil and leaves the value unchanged.
		if err := client.Do(ctx, client.B().Set().Key(k).Value("v2").Ifne("v1").Build()).Error(); !IsValkeyNil(err) {
			t.Fatalf("SET IFNE equal value: want Nil, got %v", err)
		}
		if got, err := client.Do(ctx, client.B().Get().Key(k).Build()).ToString(); err != nil || got != "v1" {
			t.Fatalf("GET after rejected SET IFNE = %q, %v; want v1", got, err)
		}
		// SET IFNE when different updates key.
		if err := client.Do(ctx, client.B().Set().Key(k).Value("v2").Ifne("other").Build()).Error(); err != nil {
			t.Fatalf("SET IFNE different value: %v", err)
		}

		// DELEX IFEQ and IFNE (Valkey 9.2 supports IFEQ and IFNE only).
		if n, err := client.Do(ctx, client.B().Delex().Key(k).Ifeq("wrong").Build()).AsInt64(); err != nil || n != 0 {
			t.Fatalf("DELEX IFEQ mismatch = %d, %v; want 0", n, err)
		}
		if n, err := client.Do(ctx, client.B().Delex().Key(k).Ifne("v2").Build()).AsInt64(); err != nil || n != 0 {
			t.Fatalf("DELEX IFNE equal = %d, %v; want 0", n, err)
		}
		if n, err := client.Do(ctx, client.B().Delex().Key(k).Ifeq("v2").Build()).AsInt64(); err != nil || n != 1 {
			t.Fatalf("DELEX IFEQ match = %d, %v; want 1", n, err)
		}
		if ex, err := client.Do(ctx, client.B().Exists().Key(k).Build()).AsInt64(); err != nil || ex != 0 {
			t.Fatalf("EXISTS after DELEX IFEQ match = %d, %v; want 0", ex, err)
		}
		if err := client.Do(ctx, client.B().Set().Key(k).Value("v3").Build()).Error(); err != nil {
			t.Fatal(err)
		}
		if n, err := client.Do(ctx, client.B().Delex().Key(k).Ifne("other").Build()).AsInt64(); err != nil || n != 1 {
			t.Fatalf("DELEX IFNE different = %d, %v; want 1", n, err)
		}
		if ex, err := client.Do(ctx, client.B().Exists().Key(k).Build()).AsInt64(); err != nil || ex != 0 {
			t.Fatalf("EXISTS after DELEX IFNE match = %d, %v; want 0", ex, err)
		}
		if n, err := client.Do(ctx, client.B().Delex().Key(k).Ifne("other").Build()).AsInt64(); err != nil || n != 0 {
			t.Fatalf("DELEX IFNE missing = %d, %v; want 0", n, err)
		}
	})

	t.Run("9.2 HOTKEYS GET and RESET", func(t *testing.T) {
		requireInMainValkeyVersion(t, v, "9.2.0")
		if !standaloneExclusive {
			t.Skip("skipping HOTKEYS RESET on non-exclusive server; set VALKEY_STANDALONE_EXCLUSIVE=1 for an exclusive server")
		}
		k := inMainTestKey(t, "hotkeys")

		origCfg, err := client.Do(ctx, client.B().ConfigGet().Parameter("hotkeys-top-k", "hotkeys-sampling-percentage", "hotkeys-window-seconds").Build()).AsStrMap()
		if err != nil {
			t.Fatalf("CONFIG GET hotkeys-*: %v", err)
		}
		for _, reqParam := range []string{"hotkeys-top-k", "hotkeys-sampling-percentage", "hotkeys-window-seconds"} {
			if _, ok := origCfg[reqParam]; !ok {
				t.Fatalf("CONFIG GET missing required hotkeys parameter %q in %v", reqParam, origCfg)
			}
		}
		t.Cleanup(func() {
			if err := client.Do(ctx, client.B().Del().Key(k).Build()).Error(); err != nil {
				t.Errorf("cleanup DEL %s: %v", k, err)
			}
			if err := client.Do(ctx, client.B().ConfigSet().ParameterValue().
				ParameterValue("hotkeys-window-seconds", origCfg["hotkeys-window-seconds"]).
				ParameterValue("hotkeys-sampling-percentage", origCfg["hotkeys-sampling-percentage"]).
				ParameterValue("hotkeys-top-k", origCfg["hotkeys-top-k"]).Build()).Error(); err != nil {
				t.Errorf("restore CONFIG SET hotkeys-*: %v", err)
			}
			if err := client.Do(ctx, client.B().HotkeysReset().Build()).Error(); err != nil {
				t.Errorf("cleanup HOTKEYS RESET: %v", err)
			}
		})

		if err := client.Do(ctx, client.B().ConfigSet().ParameterValue().
			ParameterValue("hotkeys-window-seconds", "1").
			ParameterValue("hotkeys-sampling-percentage", "100").
			ParameterValue("hotkeys-top-k", "10").Build()).Error(); err != nil {
			t.Fatalf("CONFIG SET hotkeys-*: %v", err)
		}
		if err := client.Do(ctx, client.B().HotkeysReset().Build()).Error(); err != nil {
			t.Fatalf("HOTKEYS RESET: %v", err)
		}
		if err := client.Do(ctx, client.B().Set().Key(k).Value("hot").Build()).Error(); err != nil {
			t.Fatal(err)
		}
		for range 50 {
			if err := client.Do(ctx, client.B().Get().Key(k).Build()).Error(); err != nil {
				t.Fatal(err)
			}
		}

		// HOTKEYS GET returns the last completed window; poll until window rolls over.
		found := false
		var hotkeysErr error
		pollCtx, cancelPoll := context.WithDeadline(ctx, time.Now().Add(5*time.Second))
		defer cancelPoll()
		for {
			var arr []ValkeyMessage
			arr, hotkeysErr = client.Do(pollCtx, client.B().HotkeysGet().Build()).ToArray()
			if hotkeysErr != nil {
				if errors.Is(hotkeysErr, context.DeadlineExceeded) {
					break
				}
				t.Fatalf("HOTKEYS GET: %v", hotkeysErr)
			}
			for _, elem := range arr {
				m, err := elem.AsMap()
				if err != nil {
					t.Fatalf("HOTKEYS GET entry AsMap: %v", err)
				}
				keyMsg, ok := m["key"]
				if !ok {
					continue
				}
				keyStr, err := keyMsg.ToString()
				if err != nil {
					t.Fatalf("HOTKEYS GET key ToString: %v", err)
				}
				if keyStr == k {
					dbMsg, okDB := m["db"]
					qpsMsg, okQPS := m["qps"]
					if !okDB || !okQPS {
						t.Fatalf("HOTKEYS GET entry for %q missing db/qps fields: %v", k, m)
					}
					db, err := dbMsg.AsInt64()
					if err != nil || db != 0 {
						t.Fatalf("HOTKEYS GET db = %d, %v; want 0", db, err)
					}
					qps, err := qpsMsg.AsInt64()
					if err != nil || qps <= 0 {
						t.Fatalf("HOTKEYS GET qps = %d, %v; want > 0", qps, err)
					}
					found = true
					break
				}
			}
			if found || pollCtx.Err() != nil {
				break
			}
			// Keep generating traffic so a slow CI window rollover still populates k.
			if hotkeysErr = client.Do(pollCtx, client.B().Get().Key(k).Build()).Error(); hotkeysErr != nil {
				if errors.Is(hotkeysErr, context.DeadlineExceeded) {
					break
				}
				t.Fatal(hotkeysErr)
			}
			if !waitPollInterval(pollCtx, 100*time.Millisecond) {
				break
			}
		}
		if !found {
			t.Fatalf("HOTKEYS GET did not report %q within 5s (err=%v)", k, hotkeysErr)
		}

		if got, err := client.Do(ctx, client.B().HotkeysReset().Build()).ToString(); err != nil || got != "OK" {
			t.Fatalf("HOTKEYS RESET = %q, %v; want OK", got, err)
		}
		if arr, err := client.Do(ctx, client.B().HotkeysGet().Build()).ToArray(); err != nil || len(arr) != 0 {
			t.Fatalf("HOTKEYS GET after RESET = len(%d), %v; want 0", len(arr), err)
		}
	})

	t.Run("9.2 INCREX baseline", func(t *testing.T) {
		requireInMainValkeyVersion(t, v, "9.2.0")
		kInt := inMainTestKey(t, "increx:int")
		kFlt := inMainTestKey(t, "increx:flt")
		kTTL := inMainTestKey(t, "increx:ttl")
		t.Cleanup(func() {
			cleanupDeleteKeys(t, ctx, client, kInt, kFlt, kTTL)
		})

		if got, err := client.Do(ctx, client.B().Increx().Key(kInt).Build()).AsIntSlice(); err != nil || !slices.Equal(got, []int64{1, 1}) {
			t.Fatalf("INCREX default = %v, %v; want [1 1]", got, err)
		}
		if got, err := client.Do(ctx, client.B().Increx().Key(kInt).Byint(5).Build()).AsIntSlice(); err != nil || !slices.Equal(got, []int64{6, 5}) {
			t.Fatalf("INCREX BYINT 5 = %v, %v; want [6 5]", got, err)
		}
		if got, err := client.Do(ctx, client.B().Increx().Key(kInt).Byint(10).Ubound(10).Build()).AsIntSlice(); err != nil || !slices.Equal(got, []int64{6, 0}) {
			t.Fatalf("INCREX UBOUND reject = %v, %v; want [6 0]", got, err)
		}
		if got, err := client.Do(ctx, client.B().Increx().Key(kInt).Byint(10).Ubound(10).Saturate().Build()).AsIntSlice(); err != nil || !slices.Equal(got, []int64{10, 4}) {
			t.Fatalf("INCREX UBOUND SATURATE = %v, %v; want [10 4]", got, err)
		}
		if got, err := client.Do(ctx, client.B().Increx().Key(kInt).Byint(-20).Lbound(2).Build()).AsIntSlice(); err != nil || !slices.Equal(got, []int64{10, 0}) {
			t.Fatalf("INCREX LBOUND reject = %v, %v; want [10 0]", got, err)
		}
		if got, err := client.Do(ctx, client.B().Increx().Key(kInt).Byint(-20).Lbound(2).Saturate().Build()).AsIntSlice(); err != nil || !slices.Equal(got, []int64{2, -8}) {
			t.Fatalf("INCREX LBOUND SATURATE = %v, %v; want [2 -8]", got, err)
		}
		if got, err := client.Do(ctx, client.B().Get().Key(kInt).Build()).ToString(); err != nil || got != "2" {
			t.Fatalf("GET kInt = %q, %v; want 2", got, err)
		}

		// BYFLOAT + SATURATE (reject NaN explicitly).
		fgot, err := client.Do(ctx, client.B().Increx().Key(kFlt).Byfloat(1.5).Lbound(0).Ubound(5.5).Build()).AsFloatSlice()
		if err != nil || len(fgot) != 2 || !approxEqualFloat(fgot[0], 1.5, 1e-9) || !approxEqualFloat(fgot[1], 1.5, 1e-9) {
			t.Fatalf("INCREX BYFLOAT = %v, %v; want [1.5 1.5]", fgot, err)
		}
		fgot, err = client.Do(ctx, client.B().Increx().Key(kFlt).Byfloat(10).Ubound(5.5).Saturate().Build()).AsFloatSlice()
		if err != nil || len(fgot) != 2 || !approxEqualFloat(fgot[0], 5.5, 1e-9) || !approxEqualFloat(fgot[1], 4.0, 1e-9) {
			t.Fatalf("INCREX BYFLOAT SATURATE = %v, %v; want [5.5 4.0]", fgot, err)
		}
		if got, err := client.Do(ctx, client.B().Get().Key(kFlt).Build()).AsFloat64(); err != nil || !approxEqualFloat(got, 5.5, 1e-9) {
			t.Fatalf("GET kFlt = %v, %v; want 5.5", got, err)
		}

		// Expiration modifiers + ENX + PERSIST (anchored to server TIME).
		if got, err := client.Do(ctx, client.B().Increx().Key(kTTL).Byint(1).ExSeconds(100).Enx().Build()).AsIntSlice(); err != nil || !slices.Equal(got, []int64{1, 1}) {
			t.Fatalf("INCREX EX ENX = %v, %v; want [1 1]", got, err)
		}
		beforeENXExp, err := client.Do(ctx, client.B().Pexpiretime().Key(kTTL).Build()).AsInt64()
		if err != nil || beforeENXExp <= 0 {
			t.Fatalf("PEXPIRETIME before second INCREX EX ENX = %d, %v; want > 0", beforeENXExp, err)
		}
		if got, err := client.Do(ctx, client.B().Increx().Key(kTTL).Byint(1).ExSeconds(5000).Enx().Build()).AsIntSlice(); err != nil || !slices.Equal(got, []int64{2, 1}) {
			t.Fatalf("INCREX EX ENX second = %v, %v; want [2 1]", got, err)
		}
		if afterENXExp, err := client.Do(ctx, client.B().Pexpiretime().Key(kTTL).Build()).AsInt64(); err != nil || afterENXExp != beforeENXExp {
			t.Fatalf("PEXPIRETIME after second INCREX EX ENX = %d, %v; want %d", afterENXExp, err, beforeENXExp)
		}
		if got, err := client.Do(ctx, client.B().Increx().Key(kTTL).Byint(1).PxMilliseconds(60000).Build()).AsIntSlice(); err != nil || !slices.Equal(got, []int64{3, 1}) {
			t.Fatalf("INCREX PX = %v, %v; want [3 1]", got, err)
		}
		if pttl, err := client.Do(ctx, client.B().Pttl().Key(kTTL).Build()).AsInt64(); err != nil || pttl <= 0 || pttl > 60000 {
			t.Fatalf("PTTL after INCREX PX = %d, %v; want in (0, 60000]", pttl, err)
		}
		srvNow := serverTime(t, ctx, client)
		ts := srvNow.Add(5 * time.Minute).Unix()
		if got, err := client.Do(ctx, client.B().Increx().Key(kTTL).Byint(1).ExatTimestamp(ts).Build()).AsIntSlice(); err != nil || !slices.Equal(got, []int64{4, 1}) {
			t.Fatalf("INCREX EXAT = %v, %v; want [4 1]", got, err)
		}
		if gotTS, err := client.Do(ctx, client.B().Expiretime().Key(kTTL).Build()).AsInt64(); err != nil || gotTS != ts {
			t.Fatalf("EXPIRETIME after INCREX EXAT = %d, %v; want %d", gotTS, err, ts)
		}
		tsMs := srvNow.Add(10 * time.Minute).UnixMilli()
		if got, err := client.Do(ctx, client.B().Increx().Key(kTTL).Byint(1).PxatMillisecondsTimestamp(tsMs).Build()).AsIntSlice(); err != nil || !slices.Equal(got, []int64{5, 1}) {
			t.Fatalf("INCREX PXAT = %v, %v; want [5 1]", got, err)
		}
		if gotTSMs, err := client.Do(ctx, client.B().Pexpiretime().Key(kTTL).Build()).AsInt64(); err != nil || gotTSMs != tsMs {
			t.Fatalf("PEXPIRETIME after INCREX PXAT = %d, %v; want %d", gotTSMs, err, tsMs)
		}
		if got, err := client.Do(ctx, client.B().Increx().Key(kTTL).Byint(1).Persist().Build()).AsIntSlice(); err != nil || !slices.Equal(got, []int64{6, 1}) {
			t.Fatalf("INCREX PERSIST = %v, %v; want [6 1]", got, err)
		}
		if ttl, err := client.Do(ctx, client.B().Ttl().Key(kTTL).Build()).AsInt64(); err != nil || ttl != -1 {
			t.Fatalf("TTL after INCREX PERSIST = %d, %v; want -1", ttl, err)
		}
		if got, err := client.Do(ctx, client.B().Get().Key(kTTL).Build()).ToString(); err != nil || got != "6" {
			t.Fatalf("GET kTTL = %q, %v; want 6", got, err)
		}
	})

	t.Run("9.2 XACKDEL and XDELEX", func(t *testing.T) {
		requireInMainValkeyVersion(t, v, "9.2.0")
		k := inMainTestKey(t, "stream")
		t.Cleanup(func() {
			cleanupDeleteKeys(t, ctx, client, k)
		})

		addEntry := func(v string) string {
			t.Helper()
			id, err := client.Do(ctx, client.B().Xadd().Key(k).Id("*").FieldValue().FieldValue("v", v).Build()).ToString()
			if err != nil {
				t.Fatalf("XADD %s: %v", v, err)
			}
			return id
		}
		id1, id2, id3 := addEntry("1"), addEntry("2"), addEntry("3")
		if err := client.Do(ctx, client.B().XgroupCreate().Key(k).Group("g1").Id("0").Build()).Error(); err != nil {
			t.Fatal(err)
		}
		if err := client.Do(ctx, client.B().XgroupCreate().Key(k).Group("g2").Id("0").Build()).Error(); err != nil {
			t.Fatal(err)
		}
		for _, g := range []string{"g1", "g2"} {
			if err := client.Do(ctx, client.B().Xreadgroup().Group(g, "c1").Streams().Key(k).Id(">").Build()).Error(); err != nil {
				t.Fatalf("XREADGROUP %s: %v", g, err)
			}
		}

		// XDELEX ACKED: id1 still pending -> 2; nonexistent -> -1.
		const bogus = "9999999999999-0"
		if res, err := client.Do(ctx, client.B().Xdelex().Key(k).Acked().Ids().Numids(2).Id(id1, bogus).Build()).AsIntSlice(); err != nil || !slices.Equal(res, []int64{2, -1}) {
			t.Fatalf("XDELEX ACKED pending = %v, %v; want [2 -1]", res, err)
		}
		if err := client.Do(ctx, client.B().Xack().Key(k).Group("g1").Id(id1).Build()).Error(); err != nil {
			t.Fatal(err)
		}
		if err := client.Do(ctx, client.B().Xack().Key(k).Group("g2").Id(id1).Build()).Error(); err != nil {
			t.Fatal(err)
		}
		if res, err := client.Do(ctx, client.B().Xdelex().Key(k).Acked().Ids().Numids(1).Id(id1).Build()).AsIntSlice(); err != nil || !slices.Equal(res, []int64{1}) {
			t.Fatalf("XDELEX ACKED after ack = %v, %v; want [1]", res, err)
		}
		// XDELEX KEEPREF keeps PEL references; DELREF removes them.
		if res, err := client.Do(ctx, client.B().Xdelex().Key(k).Keepref().Ids().Numids(1).Id(id2).Build()).AsIntSlice(); err != nil || !slices.Equal(res, []int64{1}) {
			t.Fatalf("XDELEX KEEPREF = %v, %v; want [1]", res, err)
		}
		if res, err := client.Do(ctx, client.B().Xdelex().Key(k).Delref().Ids().Numids(1).Id(id3).Build()).AsIntSlice(); err != nil || !slices.Equal(res, []int64{1}) {
			t.Fatalf("XDELEX DELREF = %v, %v; want [1]", res, err)
		}
		pendingIDs := func(group string) []string {
			t.Helper()
			entries, err := client.Do(ctx, client.B().Xpending().Key(k).Group(group).Start("-").End("+").Count(20).Build()).ToArray()
			if err != nil {
				t.Fatalf("XPENDING %s - + 20: %v", group, err)
			}
			ids := make([]string, 0, len(entries))
			for _, e := range entries {
				fields, err := e.ToArray()
				if err != nil || len(fields) == 0 {
					t.Fatalf("XPENDING %s entry: %v", group, err)
				}
				id, err := fields[0].ToString()
				if err != nil {
					t.Fatalf("XPENDING %s entry id: %v", group, err)
				}
				ids = append(ids, id)
			}
			return ids
		}

		// g1 and g2 should keep id2 (KEEPREF) while id1 (ACKED) and id3 (DELREF) are absent.
		for _, g := range []string{"g1", "g2"} {
			if got := pendingIDs(g); !slices.Equal(got, []string{id2}) {
				t.Fatalf("XPENDING %s after XDELEX = %v, want [%s]", g, got, id2)
			}
		}

		// XACKDEL ACKED, KEEPREF, DELREF.
		id4, id5, id6 := addEntry("4"), addEntry("5"), addEntry("6")
		for _, g := range []string{"g1", "g2"} {
			if err := client.Do(ctx, client.B().Xreadgroup().Group(g, "c1").Streams().Key(k).Id(">").Build()).Error(); err != nil {
				t.Fatalf("XREADGROUP %s batch2: %v", g, err)
			}
		}
		if res, err := client.Do(ctx, client.B().Xackdel().Key(k).Group("g1").Acked().Ids().Numids(2).Id(id4, bogus).Build()).AsIntSlice(); err != nil || !slices.Equal(res, []int64{2, -1}) {
			t.Fatalf("XACKDEL g1 ACKED = %v, %v; want [2 -1]", res, err)
		}
		if res, err := client.Do(ctx, client.B().Xackdel().Key(k).Group("g2").Acked().Ids().Numids(1).Id(id4).Build()).AsIntSlice(); err != nil || !slices.Equal(res, []int64{1}) {
			t.Fatalf("XACKDEL g2 ACKED = %v, %v; want [1]", res, err)
		}
		if res, err := client.Do(ctx, client.B().Xackdel().Key(k).Group("g1").Keepref().Ids().Numids(1).Id(id5).Build()).AsIntSlice(); err != nil || !slices.Equal(res, []int64{1}) {
			t.Fatalf("XACKDEL g1 KEEPREF = %v, %v; want [1]", res, err)
		}
		if res, err := client.Do(ctx, client.B().Xackdel().Key(k).Group("g1").Delref().Ids().Numids(1).Id(id6).Build()).AsIntSlice(); err != nil || !slices.Equal(res, []int64{1}) {
			t.Fatalf("XACKDEL g1 DELREF = %v, %v; want [1]", res, err)
		}
		// id5 was acked in g1 with KEEPREF (still pending in g2); id6 was DELREF (absent from both g1 and g2).
		if got := pendingIDs("g1"); !slices.Equal(got, []string{id2}) {
			t.Fatalf("XPENDING g1 after XACKDEL = %v, want [%s]", got, id2)
		}
		if got := pendingIDs("g2"); !slices.Equal(got, []string{id2, id5}) {
			t.Fatalf("XPENDING g2 after XACKDEL = %v, want [%s %s]", got, id2, id5)
		}
		if xlen, err := client.Do(ctx, client.B().Xlen().Key(k).Build()).AsInt64(); err != nil || xlen != 0 {
			t.Fatalf("XLEN after deleting all entries = %d, %v; want 0", xlen, err)
		}
	})

}

func runValkeyInMainClusterIntegration(t *testing.T, ctx context.Context, clusterAddrs []string, requireAllClusterSeeds, clusterExclusive bool) {
	// Cluster-specific in-main tests.
	t.Run("cluster", func(t *testing.T) {
		waitClusterReady(t, clusterAddrs, requireAllClusterSeeds, 20*time.Second)
		cc, err := NewClient(ClientOption{
			InitAddress:       clusterAddrs,
			ConnWriteTimeout:  180 * time.Second,
			PipelineMultiplex: 1,
			BlockingPoolSize:  10,
		})
		if err != nil {
			t.Fatalf("connect cluster %v: %v", clusterAddrs, err)
		}
		defer cc.Close()

		cv := detectInMainServerVersion(t, cc)
		t.Logf("cluster server (%v): valkey=%v version=%s", clusterAddrs, cv.valkey, cv)

		type clusterSlotRange struct {
			start, end int64
			id         string
		}
		listSlotRanges := func(t *testing.T) ([]clusterSlotRange, map[string]Client) {
			t.Helper()
			nodes := cc.Nodes()
			if len(nodes) == 0 {
				t.Fatalf("expected >= 1 cluster node, got 0")
			}
			nodesByID := make(map[string]Client, len(nodes))
			var anyNode Client
			for addr, n := range nodes {
				if anyNode == nil {
					anyNode = n
				}
				myID, err := n.Do(ctx, n.B().ClusterMyid().Build()).ToString()
				if err != nil || myID == "" {
					t.Fatalf("CLUSTER MYID on %s = %q, %v", addr, myID, err)
				}
				nodesByID[myID] = n
			}
			slotsArr, err := anyNode.Do(ctx, anyNode.B().ClusterSlots().Build()).ToArray()
			if err != nil || len(slotsArr) == 0 {
				t.Fatalf("CLUSTER SLOTS = len(%d), %v", len(slotsArr), err)
			}
			out := make([]clusterSlotRange, 0, len(slotsArr))
			for _, e := range slotsArr {
				parts, err := e.ToArray()
				if err != nil || len(parts) < 3 {
					t.Fatalf("unexpected CLUSTER SLOTS entry: %v", err)
				}
				s, err := parts[0].AsInt64()
				if err != nil {
					t.Fatalf("CLUSTER SLOTS start slot: %v", err)
				}
				en, err := parts[1].AsInt64()
				if err != nil {
					t.Fatalf("CLUSTER SLOTS end slot: %v", err)
				}
				master, err := parts[2].ToArray()
				if err != nil || len(master) < 3 {
					t.Fatalf("unexpected CLUSTER SLOTS master: %v", err)
				}
				id, err := master[2].ToString()
				if err != nil || id == "" {
					t.Fatalf("CLUSTER SLOTS master id = %q, %v", id, err)
				}
				out = append(out, clusterSlotRange{
					start: s,
					end:   en,
					id:    id,
				})
			}
			return out, nodesByID
		}

		// Helper to locate two distinct primaries, their IDs, and one slot range owned by primary A.
		findPrimaries := func(t *testing.T) (srcID, dstID string, startSlot, endSlot int64, nodesByID map[string]Client) {
			t.Helper()
			ranges, nodesByID := listSlotRanges(t)
			startSlot, endSlot, srcID = ranges[0].start, ranges[0].end, ranges[0].id
			for _, r := range ranges[1:] {
				if r.id != srcID {
					dstID = r.id
					break
				}
			}
			if dstID == "" {
				t.Fatalf("could not find second distinct primary in CLUSTER SLOTS")
			}
			if nodesByID[srcID] == nil || nodesByID[dstID] == nil {
				t.Fatalf("missing node clients for primaries %s / %s", srcID, dstID)
			}
			return srcID, dstID, startSlot, endSlot, nodesByID
		}

		t.Run("8.0 CLUSTER SETSLOT TIMEOUT", func(t *testing.T) {
			requireInMainValkeyVersion(t, cv, "8.0.0")
			if !clusterExclusive {
				t.Skip("skipping CLUSTER SETSLOT on non-exclusive cluster; set VALKEY_CLUSTER_EXCLUSIVE=1 for an exclusive cluster")
			}
			srcID, dstID, startSlot, _, nodesByID := findPrimaries(t)
			srcNode := nodesByID[srcID]
			// Confirm the slot has no pre-existing migration state before registering STABLE cleanup.
			nodesOut, err := srcNode.Do(ctx, srcNode.B().ClusterNodes().Build()).ToString()
			if err != nil {
				t.Fatalf("CLUSTER NODES on %s: %v", srcID, err)
			}
			// Valkey 9.x returns CLUSTER NODES as a RESP3 verbatim string prefixed with "txt:".
			nodesOut = strings.TrimPrefix(nodesOut, "txt:")
			migPrefix := fmt.Sprintf("[%d->-", startSlot)
			impPrefix := fmt.Sprintf("[%d-<-", startSlot)
			foundSelf := false
			for _, line := range strings.Split(nodesOut, "\n") {
				fields := strings.Fields(line)
				if len(fields) < 8 || fields[0] != srcID {
					continue
				}
				foundSelf = true
				for _, tok := range fields[8:] {
					if strings.HasPrefix(tok, migPrefix) || strings.HasPrefix(tok, impPrefix) {
						t.Skipf("slot %d already has pre-existing migration state %q on %s", startSlot, tok, srcID)
					}
				}
			}
			if !foundSelf {
				t.Fatalf("CLUSTER NODES on %s did not contain node entry %s", srcID, srcID)
			}
			t.Cleanup(func() {
				if err := srcNode.Do(ctx, srcNode.B().ClusterSetslot().Slot(startSlot).Stable().Build()).Error(); err != nil {
					t.Errorf("cleanup CLUSTER SETSLOT %d STABLE: %v", startSlot, err)
				}
			})
			if got, err := srcNode.Do(ctx, srcNode.B().ClusterSetslot().Slot(startSlot).Migrating().NodeId(dstID).Timeout(1000).Build()).ToString(); err != nil || got != "OK" {
				t.Fatalf("CLUSTER SETSLOT MIGRATING TIMEOUT = %q, %v; want OK", got, err)
			}
			if got, err := srcNode.Do(ctx, srcNode.B().ClusterSetslot().Slot(startSlot).Stable().Timeout(1000).Build()).ToString(); err != nil || got != "OK" {
				t.Fatalf("CLUSTER SETSLOT STABLE TIMEOUT = %q, %v; want OK", got, err)
			}
		})

		t.Run("8.0 CLUSTER SLOT-STATS", func(t *testing.T) {
			requireInMainValkeyVersion(t, cv, "8.0.0")
			ranges, nodesByID := listSlotRanges(t)
			var srcID string
			var startSlot, endSlot int64
			foundRange := false
			for _, r := range ranges {
				if r.end-r.start+1 >= 3 && nodesByID[r.id] != nil {
					srcID, startSlot, endSlot = r.id, r.start, r.end
					foundRange = true
					break
				}
			}
			if !foundRange {
				t.Skipf("no cluster primary owns a contiguous range of >= 3 slots in %v", ranges)
			}
			srcNode := nodesByID[srcID]
			origCfg, err := srcNode.Do(ctx, srcNode.B().ConfigGet().Parameter("cluster-slot-stats-enabled").Build()).AsStrMap()
			if err != nil {
				t.Fatalf("CONFIG GET cluster-slot-stats-enabled: %v", err)
			}
			prev, ok := origCfg["cluster-slot-stats-enabled"]
			if !ok {
				t.Fatalf("CONFIG GET missing cluster-slot-stats-enabled in %v", origCfg)
			}
			if prev != "yes" {
				if !clusterExclusive {
					t.Skip("skipping CONFIG SET cluster-slot-stats-enabled on non-exclusive cluster; set VALKEY_CLUSTER_EXCLUSIVE=1 for an exclusive cluster")
				}
				t.Cleanup(func() {
					if err := srcNode.Do(ctx, srcNode.B().ConfigSet().ParameterValue().ParameterValue("cluster-slot-stats-enabled", prev).Build()).Error(); err != nil {
						t.Errorf("restore cluster-slot-stats-enabled=%s: %v", prev, err)
					}
				})
				if err := srcNode.Do(ctx, srcNode.B().ConfigSet().ParameterValue().ParameterValue("cluster-slot-stats-enabled", "yes").Build()).Error(); err != nil {
					t.Fatalf("CONFIG SET cluster-slot-stats-enabled yes: %v", err)
				}
			}

			// Inspect INFO keyspace across all logical DBs because CLUSTER SLOT-STATS aggregates across
			// every database when cluster-databases > 1 (DBSIZE only checks DB 0).
			ksInfo, err := srcNode.Do(ctx, srcNode.B().Info().Section("keyspace").Build()).ToString()
			if err != nil {
				t.Fatalf("INFO keyspace on %s: %v", srcID, err)
			}
			hasPreexistingKeys, err := infoKeyspaceHasKeys(ksInfo)
			if err != nil {
				t.Fatalf("parse INFO keyspace on %s: %v", srcID, err)
			}
			emptyBeforeSeed := !hasPreexistingKeys

			// Seed distinguishable key counts (1, 2, 3) in three distinct owned slots within [startSlot, rangeEnd].
			rangeEnd := min(startSlot+5, endSlot)
			slotTags := make(map[int64]string, 3)
			for i := 0; len(slotTags) < 3 && i < 200000; i++ {
				tag := fmt.Sprintf("slotstats-%d", i)
				s := int64(cmds.Slot("{" + tag + "}"))
				if s >= startSlot && s <= rangeEnd {
					if _, exists := slotTags[s]; !exists {
						slotTags[s] = tag
					}
				}
			}
			if len(slotTags) < 3 {
				t.Fatalf("could not find 3 hash tags inside owned range [%d, %d]", startSlot, rangeEnd)
			}
			seededSlots := make([]int64, 0, len(slotTags))
			for s := range slotTags {
				seededSlots = append(seededSlots, s)
			}
			slices.Sort(seededSlots)

			prefix := inMainTestKey(t, "slotstats")
			var seededKeys []string
			t.Cleanup(func() {
				cleanupDeleteKeys(t, ctx, cc, seededKeys...)
			})
			wantMinKeys := make(map[int64]int64, 3)
			for idx, s := range seededSlots {
				countForSlot := idx + 1 // 1, 2, 3 keys -> strictly distinguishable key-count
				wantMinKeys[s] = int64(countForSlot)
				for j := range countForSlot {
					sk := fmt.Sprintf("{%s}:%s:%d", slotTags[s], prefix, j)
					// Record key before SET so cleanup still attempts deletion if reply is lost after write.
					seededKeys = append(seededKeys, sk)
					if err := cc.Do(ctx, cc.B().Set().Key(sk).Value("v").Build()).Error(); err != nil {
						t.Fatalf("seed slot %d key %s: %v", s, sk, err)
					}
				}
			}

			arr, err := srcNode.Do(ctx, srcNode.B().ClusterSlotStats().Slotsrange().StartSlot(startSlot).EndSlot(rangeEnd).Build()).ToArray()
			wantRangeLen := int(rangeEnd - startSlot + 1)
			if err != nil || len(arr) != wantRangeLen {
				t.Fatalf("CLUSTER SLOT-STATS SLOTSRANGE [%d,%d] = len(%d), %v; want %d", startSlot, rangeEnd, len(arr), err, wantRangeLen)
			}
			for i, elem := range arr {
				pair, err := elem.ToArray()
				if err != nil || len(pair) != 2 {
					t.Fatalf("unexpected SLOTSRANGE entry %d: %v", i, err)
				}
				slotID, err := pair[0].AsInt64()
				if err != nil || slotID != startSlot+int64(i) {
					t.Fatalf("SLOTSRANGE entry %d slot = %d, %v; want %d", i, slotID, err, startSlot+int64(i))
				}
				metrics, err := pair[1].AsMap()
				if err != nil {
					t.Fatalf("SLOTSRANGE slot %d metrics map: %v", slotID, err)
				}
				for _, field := range []string{"key-count", "cpu-usec", "network-bytes-in", "network-bytes-out"} {
					if _, ok := metrics[field]; !ok {
						t.Fatalf("CLUSTER SLOT-STATS slot %d missing metric %q in %v", slotID, field, metrics)
					}
				}
				if minK, ok := wantMinKeys[slotID]; ok {
					kcMsg := metrics["key-count"]
					if kc, err := kcMsg.AsInt64(); err != nil || kc < minK {
						t.Fatalf("SLOTSRANGE slot %d key-count = %d, %v; want >= %d", slotID, kc, err, minK)
					}
				}
			}

			extractOrderMetric := func(ord []ValkeyMessage, metric string) []int64 {
				t.Helper()
				vals := make([]int64, len(ord))
				seenSlots := make(map[int64]struct{}, len(ord))
				for i, elem := range ord {
					pair, err := elem.ToArray()
					if err != nil || len(pair) != 2 {
						t.Fatalf("ORDERBY %s entry %d: %v", metric, i, err)
					}
					slotID, err := pair[0].AsInt64()
					if err != nil || slotID < 0 || slotID > 16383 {
						t.Fatalf("ORDERBY %s entry %d invalid slot ID = %d, %v", metric, i, slotID, err)
					}
					if _, dup := seenSlots[slotID]; dup {
						t.Fatalf("ORDERBY %s duplicate slot ID %d in %v", metric, slotID, ord)
					}
					seenSlots[slotID] = struct{}{}
					m, err := pair[1].AsMap()
					if err != nil {
						t.Fatalf("ORDERBY %s metrics map %d: %v", metric, i, err)
					}
					mv, ok := m[metric]
					if !ok {
						t.Fatalf("ORDERBY %s entry %d missing metric %q in %v", metric, i, metric, m)
					}
					v, err := mv.AsInt64()
					if err != nil {
						t.Fatalf("ORDERBY %s value %d: %v", metric, i, err)
					}
					vals[i] = v
				}
				return vals
			}

			// Generate extra GET traffic on the third seeded slot to exercise cpu-usec accounting.
			hotKey := seededKeys[len(seededKeys)-1]
			for range 50 {
				if err := cc.Do(ctx, cc.B().Get().Key(hotKey).Build()).Error(); err != nil {
					t.Fatalf("GET %s for cpu-usec: %v", hotKey, err)
				}
			}

			ordDesc, err := srcNode.Do(ctx, srcNode.B().ClusterSlotStats().Orderby().Metric("key-count").Limit(3).Desc().Build()).ToArray()
			if err != nil || len(ordDesc) != 3 {
				t.Fatalf("CLUSTER SLOT-STATS ORDERBY key-count DESC = len(%d), %v; want 3", len(ordDesc), err)
			}
			descVals := extractOrderMetric(ordDesc, "key-count")
			if descVals[0] < descVals[1] || descVals[1] < descVals[2] || descVals[0] < 3 {
				t.Fatalf("ORDERBY key-count DESC invalid ordering: %v", descVals)
			}
			if clusterExclusive && emptyBeforeSeed && !slices.Equal(descVals, []int64{3, 2, 1}) {
				t.Fatalf("ORDERBY key-count DESC on empty exclusive cluster = %v, want [3 2 1]", descVals)
			}

			ordAsc, err := srcNode.Do(ctx, srcNode.B().ClusterSlotStats().Orderby().Metric("cpu-usec").Limit(3).Asc().Build()).ToArray()
			if err != nil || len(ordAsc) != 3 {
				t.Fatalf("CLUSTER SLOT-STATS ORDERBY cpu-usec ASC = len(%d), %v; want 3", len(ordAsc), err)
			}
			ascVals := extractOrderMetric(ordAsc, "cpu-usec")
			if ascVals[0] < 0 || ascVals[0] > ascVals[1] || ascVals[1] > ascVals[2] {
				t.Fatalf("ORDERBY cpu-usec ASC not nondecreasing non-negative: %v", ascVals)
			}
			ordCPUDesc, err := srcNode.Do(ctx, srcNode.B().ClusterSlotStats().Orderby().Metric("cpu-usec").Limit(3).Desc().Build()).ToArray()
			if err != nil || len(ordCPUDesc) != 3 {
				t.Fatalf("CLUSTER SLOT-STATS ORDERBY cpu-usec DESC = len(%d), %v; want 3", len(ordCPUDesc), err)
			}
			descCPUVals := extractOrderMetric(ordCPUDesc, "cpu-usec")
			if descCPUVals[0] < descCPUVals[1] || descCPUVals[1] < descCPUVals[2] || descCPUVals[0] < ascVals[0] {
				t.Fatalf("ORDERBY cpu-usec DESC (%v) invalid relative to ASC (%v)", descCPUVals, ascVals)
			}
			if descCPUVals[0] == 0 && ascVals[0] == 0 {
				t.Logf("ORDERBY cpu-usec reported 0 across sampled slots on fast hardware; monotonic ordering verified")
			}
		})

		t.Run("9.0 CLUSTER MIGRATESLOTS GETSLOTMIGRATIONS CANCELSLOTMIGRATIONS", func(t *testing.T) {
			requireInMainValkeyVersion(t, cv, "9.0.0")
			if !clusterExclusive {
				t.Skip("skipping slot migration/cancellation on non-exclusive cluster; set VALKEY_CLUSTER_EXCLUSIVE=1 for an exclusive cluster")
			}
			// Select a source primary owning >= 2 slots in total so migrating one slot never drains
			// its last slot (which can cause Valkey to demote an empty primary to a replica).
			ranges, nodesByID := listSlotRanges(t)
			slotCounts := make(map[string]int64, len(ranges))
			for _, r := range ranges {
				slotCounts[r.id] += r.end - r.start + 1
			}
			var srcID, dstID string
			var startSlot int64
			for _, r := range ranges {
				if slotCounts[r.id] >= 2 && nodesByID[r.id] != nil {
					srcID, startSlot = r.id, r.start
					break
				}
			}
			if srcID == "" {
				t.Skipf("no cluster primary owns >= 2 slots (counts=%v); skipping migration to avoid draining a primary's last slot", slotCounts)
			}
			for _, r := range ranges {
				if r.id != srcID && nodesByID[r.id] != nil {
					dstID = r.id
					break
				}
			}
			if dstID == "" {
				t.Skipf("could not find distinct destination primary for source %s (ranges=%v)", srcID, ranges)
			}
			srcNode, dstNode := nodesByID[srcID], nodesByID[dstID]

			// Verify migration log history is enabled on both nodes before polling GETSLOTMIGRATIONS for terminal entries.
			for _, pair := range []struct {
				label string
				node  Client
			}{{"src", srcNode}, {"dst", dstNode}} {
				cfg, err := pair.node.Do(ctx, pair.node.B().ConfigGet().Parameter("cluster-slot-migration-log-max-len").Build()).AsStrMap()
				if err != nil {
					t.Fatalf("CONFIG GET cluster-slot-migration-log-max-len (%s): %v", pair.label, err)
				}
				if raw, ok := cfg["cluster-slot-migration-log-max-len"]; ok {
					maxLen, err := strconv.Atoi(strings.TrimSpace(raw))
					if err != nil {
						t.Fatalf("parse cluster-slot-migration-log-max-len=%q (%s): %v", raw, pair.label, err)
					}
					if maxLen < 1 {
						t.Skipf("cluster-slot-migration-log-max-len=%d on %s; migration log history disabled", maxLen, pair.label)
					}
				}
			}

			parseMigrationEntry := func(elem ValkeyMessage, requireOpTarget bool) (name, op, target, state string, err error) {
				m, err := elem.AsMap()
				if err != nil {
					return "", "", "", "", fmt.Errorf("entry AsMap: %w", err)
				}
				nameMsg, ok := m["name"]
				if !ok {
					return "", "", "", "", fmt.Errorf("entry missing \"name\" in %v", m)
				}
				name, err = nameMsg.ToString()
				if err != nil || name == "" {
					return "", "", "", "", fmt.Errorf("entry \"name\"=%q: %v", name, err)
				}
				stateMsg, ok := m["state"]
				if !ok {
					return "", "", "", "", fmt.Errorf("entry %q missing \"state\" in %v", name, m)
				}
				state, err = stateMsg.ToString()
				if err != nil || state == "" {
					return "", "", "", "", fmt.Errorf("entry %q \"state\"=%q: %v", name, state, err)
				}
				if requireOpTarget {
					opMsg, ok := m["operation"]
					if !ok {
						return "", "", "", "", fmt.Errorf("entry %q missing \"operation\" in %v", name, m)
					}
					op, err = opMsg.ToString()
					if err != nil || op == "" {
						return "", "", "", "", fmt.Errorf("entry %q \"operation\"=%q: %v", name, op, err)
					}
					targetMsg, ok := m["target_node"]
					if !ok {
						return "", "", "", "", fmt.Errorf("entry %q missing \"target_node\" in %v", name, m)
					}
					target, err = targetMsg.ToString()
					if err != nil || target == "" {
						return "", "", "", "", fmt.Errorf("entry %q \"target_node\"=%q: %v", name, target, err)
					}
				}
				return name, op, target, state, nil
			}

			// Verify via read-only GETSLOTMIGRATIONS that no active migration exists before invoking CANCELSLOTMIGRATIONS.
			assertNoOngoingMigrations := func(label string, node Client) {
				t.Helper()
				arr, err := node.Do(ctx, node.B().ClusterGetslotmigrations().Build()).ToArray()
				if err != nil {
					t.Fatalf("CLUSTER GETSLOTMIGRATIONS (%s): %v", label, err)
				}
				for _, elem := range arr {
					name, _, _, state, err := parseMigrationEntry(elem, false)
					if err != nil {
						t.Fatalf("CLUSTER GETSLOTMIGRATIONS (%s) parse error: %v", label, err)
					}
					if state != "success" && state != "failed" && state != "cancelled" {
						t.Fatalf("refusing to cancel pre-existing ongoing migration %q on %s (state=%q)", name, label, state)
					}
				}
			}
			assertNoOngoingMigrations("src", srcNode)
			assertNoOngoingMigrations("dst", dstNode)

			// When idle on an exclusive fixture, CANCELSLOTMIGRATIONS returns "No migrations ongoing".
			cancelErr := srcNode.Do(ctx, srcNode.B().ClusterCancelslotmigrations().Build()).Error()
			if cancelErr == nil || !strings.Contains(cancelErr.Error(), "No migrations ongoing") {
				t.Fatalf("idle CLUSTER CANCELSLOTMIGRATIONS: want No migrations ongoing, got %v", cancelErr)
			}

			snapshotMigrationNames := func(node Client) (map[string]struct{}, error) {
				arr, err := node.Do(ctx, node.B().ClusterGetslotmigrations().Build()).ToArray()
				if err != nil {
					return nil, err
				}
				names := make(map[string]struct{}, len(arr))
				for _, elem := range arr {
					name, _, _, _, err := parseMigrationEntry(elem, false)
					if err != nil {
						return nil, err
					}
					names[name] = struct{}{}
				}
				return names, nil
			}

			waitMigrationSuccess := func(node Client, op, targetID string, seen map[string]struct{}) error {
				pollCtx, cancel := context.WithDeadline(ctx, time.Now().Add(15*time.Second))
				defer cancel()
				for {
					arr, err := node.Do(pollCtx, node.B().ClusterGetslotmigrations().Build()).ToArray()
					if err != nil {
						return fmt.Errorf("wait %s migration to %s: %w", op, targetID, err)
					}
					for _, elem := range arr {
						name, eOp, eTarget, eState, err := parseMigrationEntry(elem, true)
						if err != nil {
							return err
						}
						if _, alreadySeen := seen[name]; alreadySeen {
							continue
						}
						if eOp == op && eTarget == targetID {
							if eState == "success" {
								return nil
							}
							if eState == "failed" || eState == "cancelled" {
								return fmt.Errorf("migration %q %s -> %s ended in state %q", name, op, targetID, eState)
							}
						}
					}
					if !waitPollInterval(pollCtx, 50*time.Millisecond) {
						break
					}
				}
				return fmt.Errorf("timed out waiting for %s migration to %s", op, targetID)
			}

			// Wait until no active migration job remains in a non-terminal state on node.
			// This acts as a barrier when failover was already granted before cancellation.
			waitNoActiveMigrations := func(node Client, label string) error {
				pollCtx, cancel := context.WithDeadline(ctx, time.Now().Add(15*time.Second))
				defer cancel()
				for {
					arr, err := node.Do(pollCtx, node.B().ClusterGetslotmigrations().Build()).ToArray()
					if err != nil {
						return fmt.Errorf("wait active migrations on %s: %w", label, err)
					}
					active := false
					for _, elem := range arr {
						_, _, _, state, err := parseMigrationEntry(elem, false)
						if err != nil {
							return fmt.Errorf("parse migration on %s: %w", label, err)
						}
						if state != "success" && state != "failed" && state != "cancelled" {
							active = true
							break
						}
					}
					if !active {
						return nil
					}
					if !waitPollInterval(pollCtx, 50*time.Millisecond) {
						break
					}
				}
				return fmt.Errorf("timed out waiting for active migrations on %s to reach a terminal state", label)
			}

			slotOwnerID := func(reqCtx context.Context, node Client, slot int64) (string, error) {
				slotsArr, err := node.Do(reqCtx, node.B().ClusterSlots().Build()).ToArray()
				if err != nil {
					return "", err
				}
				for _, e := range slotsArr {
					parts, err := e.ToArray()
					if err != nil || len(parts) < 3 {
						return "", fmt.Errorf("malformed CLUSTER SLOTS entry: %v", err)
					}
					s, err := parts[0].AsInt64()
					if err != nil {
						return "", fmt.Errorf("CLUSTER SLOTS start: %w", err)
					}
					en, err := parts[1].AsInt64()
					if err != nil {
						return "", fmt.Errorf("CLUSTER SLOTS end: %w", err)
					}
					if slot < s || slot > en {
						continue
					}
					master, err := parts[2].ToArray()
					if err != nil || len(master) < 3 {
						return "", fmt.Errorf("malformed CLUSTER SLOTS master: %v", err)
					}
					id, err := master[2].ToString()
					if err != nil || id == "" {
						return "", fmt.Errorf("CLUSTER SLOTS master id = %q: %v", id, err)
					}
					return id, nil
				}
				return "", fmt.Errorf("slot %d not found in CLUSTER SLOTS", slot)
			}

			waitSlotOwnerConverged := func(slot int64, wantOwner string, timeout time.Duration, nodes ...Client) (string, error) {
				pollCtx, cancel := context.WithDeadline(ctx, time.Now().Add(timeout))
				defer cancel()
				var lastOwners []string
				var lastErr error
				for {
					owners := make([]string, len(nodes))
					allOK := true
					for i, n := range nodes {
						id, err := slotOwnerID(pollCtx, n, slot)
						if err != nil {
							lastErr = err
							allOK = false
							break
						}
						owners[i] = id
					}
					if allOK && len(owners) > 0 {
						lastErr = nil
						lastOwners = owners
						agreed := owners[0]
						same := wantOwner == "" || agreed == wantOwner
						for _, o := range owners[1:] {
							if o != agreed {
								same = false
								break
							}
						}
						if same {
							return agreed, nil
						}
					}
					if !waitPollInterval(pollCtx, 50*time.Millisecond) {
						break
					}
				}
				return "", fmt.Errorf("slot %d owners did not converge (want=%q, last=%v, err=%v)", slot, wantOwner, lastOwners, lastErr)
			}

			cancelIfOngoing := func(label string, node Client) {
				if err := node.Do(ctx, node.B().ClusterCancelslotmigrations().Build()).Error(); err != nil && !strings.Contains(err.Error(), "No migrations ongoing") {
					t.Errorf("cleanup CLUSTER CANCELSLOTMIGRATIONS (%s): %v", label, err)
				}
			}

			// Always wait for any in-flight import/export to reach a terminal state, then restore startSlot to srcNode.
			startedMigration := false
			t.Cleanup(func() {
				if !startedMigration {
					return
				}
				cancelIfOngoing("src", srcNode)
				cancelIfOngoing("dst", dstNode)
				if err := waitNoActiveMigrations(dstNode, "dst"); err != nil {
					t.Errorf("cleanup: %v", err)
					return
				}
				if err := waitNoActiveMigrations(srcNode, "src"); err != nil {
					t.Errorf("cleanup: %v", err)
					return
				}
				owner, err := waitSlotOwnerConverged(startSlot, "", 10*time.Second, srcNode, dstNode)
				if err != nil {
					t.Errorf("cleanup: %v", err)
					return
				}
				if owner == srcID {
					return
				}
				if owner != dstID {
					t.Errorf("cleanup: unexpected owner %s for slot %d (want %s or %s)", owner, startSlot, srcID, dstID)
					return
				}
				seenDst, err := snapshotMigrationNames(dstNode)
				if err != nil {
					t.Errorf("cleanup: snapshot dst migrations: %v", err)
					return
				}
				seenSrc, err := snapshotMigrationNames(srcNode)
				if err != nil {
					t.Errorf("cleanup: snapshot src migrations: %v", err)
					return
				}
				if err := dstNode.Do(ctx, dstNode.B().ClusterMigrateslots().Slotsrange().Slotsrange(startSlot, startSlot).Node(srcID).Build()).Error(); err != nil {
					t.Errorf("cleanup: CLUSTER MIGRATESLOTS rollback dst->src: %v", err)
					return
				}
				if err := waitMigrationSuccess(dstNode, "EXPORT", srcID, seenDst); err != nil {
					t.Errorf("cleanup: wait dst EXPORT rollback: %v", err)
				}
				if err := waitMigrationSuccess(srcNode, "IMPORT", srcID, seenSrc); err != nil {
					t.Errorf("cleanup: wait src IMPORT rollback: %v", err)
				}
				if _, err := waitSlotOwnerConverged(startSlot, srcID, 10*time.Second, srcNode, dstNode); err != nil {
					t.Errorf("cleanup: slot %d not restored to src %s: %v", startSlot, srcID, err)
				}
			})

			seenSrc, err := snapshotMigrationNames(srcNode)
			if err != nil {
				t.Fatalf("snapshot src migrations: %v", err)
			}
			seenDst, err := snapshotMigrationNames(dstNode)
			if err != nil {
				t.Fatalf("snapshot dst migrations: %v", err)
			}

			startedMigration = true
			if got, err := srcNode.Do(ctx, srcNode.B().ClusterMigrateslots().Slotsrange().Slotsrange(startSlot, startSlot).Node(dstID).Build()).ToString(); err != nil || got != "OK" {
				t.Fatalf("CLUSTER MIGRATESLOTS src->dst = %q, %v; want OK", got, err)
			}
			if err := waitMigrationSuccess(srcNode, "EXPORT", dstID, seenSrc); err != nil {
				t.Fatalf("wait src EXPORT: %v", err)
			}
			if err := waitMigrationSuccess(dstNode, "IMPORT", dstID, seenDst); err != nil {
				t.Fatalf("wait dst IMPORT: %v", err)
			}
			if _, err := waitSlotOwnerConverged(startSlot, dstID, 10*time.Second, srcNode, dstNode); err != nil {
				t.Fatalf("slot %d owner after src->dst: %v", startSlot, err)
			}

			// Explicitly migrate back and verify both EXPORT and IMPORT complete cleanly.
			seenDstRestore, err := snapshotMigrationNames(dstNode)
			if err != nil {
				t.Fatalf("snapshot dst migrations before restore: %v", err)
			}
			seenSrcRestore, err := snapshotMigrationNames(srcNode)
			if err != nil {
				t.Fatalf("snapshot src migrations before restore: %v", err)
			}
			if got, err := dstNode.Do(ctx, dstNode.B().ClusterMigrateslots().Slotsrange().Slotsrange(startSlot, startSlot).Node(srcID).Build()).ToString(); err != nil || got != "OK" {
				t.Fatalf("CLUSTER MIGRATESLOTS dst->src = %q, %v; want OK", got, err)
			}
			if err := waitMigrationSuccess(dstNode, "EXPORT", srcID, seenDstRestore); err != nil {
				t.Fatalf("wait dst EXPORT restore: %v", err)
			}
			if err := waitMigrationSuccess(srcNode, "IMPORT", srcID, seenSrcRestore); err != nil {
				t.Fatalf("wait src IMPORT restore: %v", err)
			}
			if _, err := waitSlotOwnerConverged(startSlot, srcID, 10*time.Second, srcNode, dstNode); err != nil {
				t.Fatalf("slot %d owner after dst->src restore: %v", startSlot, err)
			}
		})

		t.Run("9.1 CLUSTERSCAN", func(t *testing.T) {
			requireInMainValkeyVersion(t, cv, "9.1.0")
			prefix := inMainTestKey(t, "cscan")
			const count = 150
			keys := make([]string, count)
			wantAll := make(map[string]struct{}, count)
			seedCmds := make(Commands, count+2)
			for i := range count {
				keys[i] = fmt.Sprintf("%s:%03d", prefix, i)
				wantAll[keys[i]] = struct{}{}
				seedCmds[i] = cc.B().Set().Key(keys[i]).Value("v").Build()
			}
			// Seed a matching-prefix non-string key to prove TYPE string excludes it,
			// and a non-matching-prefix string key in keys[0]'s exact slot to prove MATCH excludes it in both scans.
			nonStrKey := prefix + ":nonstring"
			nonMatchSlot0Key := inMainTestKey(t, "cscanother") + ":{" + keys[0] + "}"
			seedCmds[count] = cc.B().Hset().Key(nonStrKey).FieldValue().FieldValue("f", "v").Build()
			seedCmds[count+1] = cc.B().Set().Key(nonMatchSlot0Key).Value("v").Build()
			allSeeded := append(append(slices.Clone(keys), nonStrKey), nonMatchSlot0Key)
			t.Cleanup(func() {
				cleanupDeleteMulti(t, ctx, cc, allSeeded)
			})
			for i, r := range cc.DoMulti(ctx, seedCmds...) {
				if err := r.Error(); err != nil {
					t.Fatalf("seed key %d: %v", i, err)
				}
			}

			scanner := NewClusterScanner(func(cursor string) (ClusterScanEntry, error) {
				return cc.Do(ctx, cc.B().Clusterscan().Cursor(cursor).Match(prefix+":*").Count(50).Type("string").Build()).AsClusterScanEntry()
			})
			seen := make(map[string]struct{}, count)
			for k := range scanner.Iter() {
				seen[k] = struct{}{}
			}
			if err := scanner.Err(); err != nil {
				t.Fatalf("ClusterScanner: %v", err)
			}
			if !maps.Equal(seen, wantAll) {
				_, hasNonStr := seen[nonStrKey]
				_, hasNonMatch := seen[nonMatchSlot0Key]
				t.Fatalf("CLUSTERSCAN MATCH+TYPE key set mismatch: got %d keys (has nonstring=%v has nonmatch=%v), want exact %d string keys", len(seen), hasNonStr, hasNonMatch, len(wantAll))
			}

			// Verify SLOT filter returns the exact subset of matching keys in keys[0]'s slot
			// (excluding keys in other slots AND excluding nonMatchSlot0Key in slot0).
			slot0, err := cc.Do(ctx, cc.B().ClusterKeyslot().Key(keys[0]).Build()).AsInt64()
			if err != nil {
				t.Fatalf("CLUSTER KEYSLOT: %v", err)
			}
			if nmSlot := int64(cmds.Slot(nonMatchSlot0Key)); nmSlot != slot0 {
				t.Fatalf("nonMatchSlot0Key slot = %d, want %d", nmSlot, slot0)
			}
			wantSlot := make(map[string]struct{})
			otherSlotCount := 0
			for _, k := range append(slices.Clone(keys), nonStrKey) {
				if int64(cmds.Slot(k)) == slot0 {
					wantSlot[k] = struct{}{}
				} else {
					otherSlotCount++
				}
			}
			if otherSlotCount == 0 {
				t.Fatalf("expected at least one matching key outside slot %d", slot0)
			}

			slotScanner := NewClusterScanner(func(cursor string) (ClusterScanEntry, error) {
				return cc.Do(ctx, cc.B().Clusterscan().Cursor(cursor).Match(prefix+":*").Slot(slot0).Build()).AsClusterScanEntry()
			})
			gotSlot := make(map[string]struct{})
			for k := range slotScanner.Iter() {
				gotSlot[k] = struct{}{}
			}
			if err := slotScanner.Err(); err != nil || !maps.Equal(gotSlot, wantSlot) {
				t.Fatalf("CLUSTERSCAN SLOT %d = %v (err=%v), want exact %v", slot0, gotSlot, err, wantSlot)
			}
		})

		t.Run("9.1.5 cluster MSETEX", func(t *testing.T) {
			// Valkey 9.1.0-9.1.4 lacked getkeys_proc for MSETEX (valkey #4951); fixed in 9.1.5.
			requireInMainValkeyVersion(t, cv, "9.1.5")
			tag := inMainTestKey(t, "cmsetex")
			k1, k2 := "{"+tag+"}:1", "{"+tag+"}:2"
			t.Cleanup(func() {
				cleanupDeleteKeys(t, ctx, cc, k1, k2)
			})
			if n, err := cc.Do(ctx, cc.B().Msetex().Numkeys(2).KeyValue().KeyValue(k1, "a").KeyValue(k2, "b").ExSeconds(120).Build()).AsInt64(); err != nil || n != 1 {
				t.Fatalf("cluster MSETEX = %d, %v; want 1", n, err)
			}
			for mk, want := range map[string]string{k1: "a", k2: "b"} {
				if got, err := cc.Do(ctx, cc.B().Get().Key(mk).Build()).ToString(); err != nil || got != want {
					t.Fatalf("cluster GET %s after MSETEX = %q, %v; want %s", mk, got, err, want)
				}
				if ttl, err := cc.Do(ctx, cc.B().Ttl().Key(mk).Build()).AsInt64(); err != nil || ttl <= 0 || ttl > 120 {
					t.Fatalf("cluster TTL %s after MSETEX = %d, %v; want in (0, 120]", mk, ttl, err)
				}
			}
		})
	})
}

func TestValkeyClusterDatabasesIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	defer ShouldNotLeak(SetupLeakDetection())

	addrs, ok := lookupEnvAddrs(t, "VALKEY_CLUSTERDB_ADDRS")
	if !ok {
		if _, hasStandalone := os.LookupEnv("VALKEY_ADDR"); hasStandalone {
			t.Skip("skipping TestValkeyClusterDatabasesIntegration when VALKEY_ADDR is set without VALKEY_CLUSTERDB_ADDRS")
		}
		if _, hasCluster := os.LookupEnv("VALKEY_CLUSTER_ADDRS"); hasCluster {
			t.Skip("skipping TestValkeyClusterDatabasesIntegration when VALKEY_CLUSTER_ADDRS is set without VALKEY_CLUSTERDB_ADDRS")
		}
		addrs = []string{"127.0.0.1:7021", "127.0.0.1:7022", "127.0.0.1:7023"}
	}
	waitClusterReady(t, addrs, !ok, 20*time.Second)

	c0, err := NewClient(ClientOption{
		InitAddress:       addrs,
		SelectDB:          0,
		ConnWriteTimeout:  180 * time.Second,
		PipelineMultiplex: 1,
		BlockingPoolSize:  10,
	})
	if err != nil {
		t.Fatalf("connect clusterdb DB 0 %v: %v", addrs, err)
	}
	defer c0.Close()

	ctx := context.Background()
	v := detectInMainServerVersion(t, c0)
	requireInMainValkeyVersion(t, v, "9.0.0")

	c1, err := NewClient(ClientOption{
		InitAddress:       addrs,
		SelectDB:          1,
		ConnWriteTimeout:  180 * time.Second,
		PipelineMultiplex: 1,
		BlockingPoolSize:  10,
	})
	if err != nil {
		t.Fatalf("connect clusterdb DB 1 %v: %v", addrs, err)
	}
	defer c1.Close()

	// Discover primary slot ranges BEFORE seeding so even an uneven cluster (e.g. a primary owning
	// only slot 0) is guaranteed to receive a seeded key on every primary.
	type slotRange struct {
		start, end int64
		primaryID  string
	}
	var anyNode Client
	for _, n := range c0.Nodes() {
		anyNode = n
		break
	}
	if anyNode == nil {
		t.Fatalf("no cluster nodes discovered for %v", addrs)
	}
	slotsArr, err := anyNode.Do(ctx, anyNode.B().ClusterSlots().Build()).ToArray()
	if err != nil || len(slotsArr) == 0 {
		t.Fatalf("clusterdb CLUSTER SLOTS = len(%d), %v", len(slotsArr), err)
	}
	var ranges []slotRange
	primaryOrder := make([]string, 0, len(slotsArr))
	seenPrimary := make(map[string]struct{})
	for _, e := range slotsArr {
		parts, err := e.ToArray()
		if err != nil || len(parts) < 3 {
			t.Fatalf("unexpected clusterdb CLUSTER SLOTS entry: %v", err)
		}
		s, err := parts[0].AsInt64()
		if err != nil {
			t.Fatalf("clusterdb slot start: %v", err)
		}
		en, err := parts[1].AsInt64()
		if err != nil {
			t.Fatalf("clusterdb slot end: %v", err)
		}
		master, err := parts[2].ToArray()
		if err != nil || len(master) < 3 {
			t.Fatalf("unexpected clusterdb master: %v", err)
		}
		id, err := master[2].ToString()
		if err != nil || id == "" {
			t.Fatalf("clusterdb master id: %v", err)
		}
		ranges = append(ranges, slotRange{start: s, end: en, primaryID: id})
		if _, ok := seenPrimary[id]; !ok {
			seenPrimary[id] = struct{}{}
			primaryOrder = append(primaryOrder, id)
		}
	}
	if len(primaryOrder) < 2 {
		t.Fatalf("cross-shard clusterdb test requires >= 2 primaries, got %d", len(primaryOrder))
	}

	prefix := inMainTestKey(t, "cdb")
	const numKeys = 30
	keys := make([]string, 0, numKeys)
	shardKeyIdx := make(map[string]int, len(primaryOrder))

	// First pick one key guaranteed to land on each primary shard.
	for _, pid := range primaryOrder {
		var found string
		for n := 0; n < 500000; n++ {
			cand := fmt.Sprintf("{%s-p%d}:%s", prefix, n, pid[:min(8, len(pid))])
			s := int64(cmds.Slot(cand))
			matched := false
			for _, r := range ranges {
				if r.primaryID == pid && s >= r.start && s <= r.end {
					matched = true
					break
				}
			}
			if matched {
				found = cand
				break
			}
		}
		if found == "" {
			t.Fatalf("could not generate a key hashing to clusterdb primary %s", pid)
		}
		shardKeyIdx[pid] = len(keys)
		keys = append(keys, found)
	}
	for i := len(keys); i < numKeys; i++ {
		keys = append(keys, fmt.Sprintf("%s:%02d", prefix, i))
	}

	// Registered after c1.Close() so LIFO deletes all keys while both clients are still open,
	// before c1.Close(), c0.Close(), and ShouldNotLeak.
	defer func() {
		cleanupDeleteMulti(t, ctx, c0, keys)
		cleanupDeleteMulti(t, ctx, c1, keys)
	}()

	// Write distinct values to the same keys across shards in DB 0 and DB 1 (bounded EX as crash-safe fallback).
	for i, k := range keys {
		if err := c0.Do(ctx, c0.B().Set().Key(k).Value(fmt.Sprintf("db0-%d", i)).ExSeconds(300).Build()).Error(); err != nil {
			t.Fatalf("DB 0 SET %s: %v", k, err)
		}
		if err := c1.Do(ctx, c1.B().Set().Key(k).Value(fmt.Sprintf("db1-%d", i)).ExSeconds(300).Build()).Error(); err != nil {
			t.Fatalf("DB 1 SET %s: %v", k, err)
		}
	}

	// Verify strict per-DB isolation across all seeded keys via both Do and DoCache.
	for i, k := range keys {
		want0, want1 := fmt.Sprintf("db0-%d", i), fmt.Sprintf("db1-%d", i)
		if got0, err := c0.Do(ctx, c0.B().Get().Key(k).Build()).ToString(); err != nil || got0 != want0 {
			t.Fatalf("DB 0 Do GET %s = %q, %v; want %s", k, got0, err, want0)
		}
		if got1, err := c1.Do(ctx, c1.B().Get().Key(k).Build()).ToString(); err != nil || got1 != want1 {
			t.Fatalf("DB 1 Do GET %s = %q, %v; want %s", k, got1, err, want1)
		}
		if got0, err := c0.DoCache(ctx, c0.B().Get().Key(k).Cache(), time.Minute).ToString(); err != nil || got0 != want0 {
			t.Fatalf("DB 0 DoCache GET %s = %q, %v; want %s", k, got0, err, want0)
		}
		if got1, err := c1.DoCache(ctx, c1.B().Get().Key(k).Cache(), time.Minute).ToString(); err != nil || got1 != want1 {
			t.Fatalf("DB 1 DoCache GET %s = %q, %v; want %s", k, got1, err, want1)
		}
	}

	for _, primaryID := range primaryOrder {
		idx := shardKeyIdx[primaryID]
		k := keys[idx]
		want0, want1 := fmt.Sprintf("db0-%d", idx), fmt.Sprintf("db1-%d", idx)
		wantUpdated := fmt.Sprintf("db1-updated-%d", idx)

		// Confirm DB 1 client-side cache is warm on this shard before invalidating.
		cached := c1.DoCache(ctx, c1.B().Get().Key(k).Cache(), time.Minute)
		if got, err := cached.ToString(); !cached.IsCacheHit() || err != nil || got != want1 {
			t.Fatalf("shard %s DB 1 warm cache GET %s = (hit=%v val=%q err=%v), want (true, %s, nil)", primaryID, k, cached.IsCacheHit(), got, err, want1)
		}

		// Updating k in DB 1 invalidates DB 1 cache on this shard without altering DB 0.
		if err := c1.Do(ctx, c1.B().Set().Key(k).Value(wantUpdated).ExSeconds(300).Build()).Error(); err != nil {
			t.Fatalf("shard %s DB 1 update %s: %v", primaryID, k, err)
		}
		var updated string
		var pollErr error
		pollCtx, cancelPoll := context.WithDeadline(ctx, time.Now().Add(3*time.Second))
		for {
			updated, pollErr = c1.DoCache(pollCtx, c1.B().Get().Key(k).Cache(), time.Minute).ToString()
			if pollErr == nil && updated == wantUpdated {
				break
			}
			if !waitPollInterval(pollCtx, 20*time.Millisecond) {
				break
			}
		}
		cancelPoll()
		if pollErr != nil || updated != wantUpdated {
			t.Fatalf("shard %s DB 1 cached GET %s was not invalidated: got %q (err=%v), want %s", primaryID, k, updated, pollErr, wantUpdated)
		}
		if still0, err := c0.Do(ctx, c0.B().Get().Key(k).Build()).ToString(); err != nil || still0 != want0 {
			t.Fatalf("shard %s DB 0 uncached GET %s = %q, %v; want %s", primaryID, k, still0, err, want0)
		}
		if still0, err := c0.DoCache(ctx, c0.B().Get().Key(k).Cache(), time.Minute).ToString(); err != nil || still0 != want0 {
			t.Fatalf("shard %s DB 0 DoCache GET %s = %q, %v; want %s", primaryID, k, still0, err, want0)
		}
	}
}
