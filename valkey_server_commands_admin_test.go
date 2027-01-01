package valkey

import (
	"context"
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"
)

// TestServerCommandsAdmin runs the ACL role and CONFIG INFO builders (Valkey 9.2) and SCRIPT DEBUG with an
// engine (Valkey 9.1) against a live server. The target defaults to the compatvalkey92 service of
// docker-compose.yml and can be changed with VALKEY92_ADDR. An unreachable server fails the test, so a server
// that did not start is not hidden as a skip; a server without these commands is skipped.
// SHUTDOWN FAILOVER is not run here, because it could stop the shared server.
func TestServerCommandsAdmin(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	addr := os.Getenv("VALKEY92_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6383"
	}
	client, err := NewClient(ClientOption{InitAddress: []string{addr}})
	if err != nil {
		t.Fatalf("valkey 9.2 is not reachable at %s: %v", addr, err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	t.Run("ACL roles", func(t *testing.T) {
		// a name per run, so runs that share a server don't change or delete each other's role
		role := fmt.Sprintf("valkey-go-test-role-%d", time.Now().UnixNano())
		if err := client.Do(ctx, client.B().AclSetrole().Rolename(role).Rule("+@read", "~cache:*").Build()).Error(); err != nil {
			if strings.Contains(err.Error(), "unknown subcommand") {
				t.Skipf("ACL roles are not supported: %v", err)
			}
			t.Fatalf("ACL SETROLE: %v", err)
		}
		defer client.Do(context.Background(), client.B().AclDelrole().Rolename(role).Build())

		if roles, err := client.Do(ctx, client.B().AclRoles().Build()).AsStrSlice(); err != nil || !slices.Contains(roles, role) {
			t.Fatalf("ACL ROLES: %v %v", roles, err)
		}
		rules, err := client.Do(ctx, client.B().AclGetrole().Rolename(role).Build()).AsMap()
		if err != nil {
			t.Fatalf("ACL GETROLE: %v", err)
		}
		commands, keys := rules["commands"], rules["keys"]
		if s, err := commands.ToString(); err != nil || !strings.Contains(s, "+@read") {
			t.Fatalf("ACL GETROLE commands: %q %v", s, err)
		}
		if s, err := keys.ToString(); err != nil || s != "~cache:*" {
			t.Fatalf("ACL GETROLE keys: %q %v", s, err)
		}

		before, err := client.Do(ctx, client.B().AclDigest().Build()).ToString()
		if err != nil || before == "" {
			t.Fatalf("ACL DIGEST: %q %v", before, err)
		}
		if err := client.Do(ctx, client.B().AclSetrole().Rolename(role).Rule("+@write").Build()).Error(); err != nil {
			t.Fatalf("ACL SETROLE (update): %v", err)
		}
		if after, err := client.Do(ctx, client.B().AclDigest().Build()).ToString(); err != nil || after == before {
			t.Fatalf("ACL DIGEST should change after ACL SETROLE: %q %q %v", before, after, err)
		}

		if n, err := client.Do(ctx, client.B().AclDelrole().Rolename(role).Build()).AsInt64(); err != nil || n != 1 {
			t.Fatalf("ACL DELROLE: %v %v", n, err)
		}
		if roles, err := client.Do(ctx, client.B().AclRoles().Build()).AsStrSlice(); err != nil || slices.Contains(roles, role) {
			t.Fatalf("ACL ROLES after ACL DELROLE: %v %v", roles, err)
		}
	})

	t.Run("CONFIG INFO", func(t *testing.T) {
		params, err := client.Do(ctx, client.B().ConfigInfo().Pattern("maxmemory", "maxclients").Build()).ToArray()
		if err != nil {
			if strings.Contains(err.Error(), "unknown subcommand") {
				t.Skipf("CONFIG INFO is not supported: %v", err)
			}
			t.Fatalf("CONFIG INFO: %v", err)
		}
		var names []string
		for _, p := range params {
			info, err := p.AsMap()
			if err != nil {
				t.Fatalf("CONFIG INFO entry: %v", err)
			}
			field := info["name"]
			name, err := field.ToString()
			if err != nil {
				t.Fatalf("CONFIG INFO name: %v", err)
			}
			names = append(names, name)
		}
		sort.Strings(names)
		if strings.Join(names, ",") != "maxclients,maxmemory" {
			t.Fatalf("CONFIG INFO: %v", names)
		}
	})

	t.Run("SCRIPT DEBUG engine", func(t *testing.T) {
		if err := client.Do(ctx, client.B().ScriptDebug().No().Engine("lua").Build()).Error(); err != nil {
			if strings.Contains(err.Error(), "wrong number of arguments") || strings.Contains(err.Error(), "No scripting engine found") {
				t.Skipf("SCRIPT DEBUG with an engine is not supported: %v", err)
			}
			t.Fatalf("SCRIPT DEBUG NO lua: %v", err)
		}
		if err := client.Do(ctx, client.B().ScriptDebug().No().Engine("no-such-engine").Build()).Error(); err == nil || !strings.Contains(err.Error(), "no-such-engine") {
			t.Fatalf("SCRIPT DEBUG with an unknown engine should fail: %v", err)
		}
	})
}
