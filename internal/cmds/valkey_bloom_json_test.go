package cmds

import (
	"reflect"
	"strings"
	"testing"
)

func TestValkeyBloomAndJSONBuildersAndFlags(t *testing.T) {
	b := NewBuilder(InitSlot)

	t.Run("BF.CARD read-only and cacheable", func(t *testing.T) {
		cmd := b.BfCard().Key("bf:k").Build()
		if !reflect.DeepEqual(cmd.Commands(), []string{"BF.CARD", "bf:k"}) {
			t.Fatalf("unexpected commands: %v", cmd.Commands())
		}
		if cmd.Slot() != slot("bf:k") {
			t.Fatalf("BF.CARD slot = %d, want %d", cmd.Slot(), slot("bf:k"))
		}
		if !cmd.IsReadOnly() || !cmd.IsRetryable() || cmd.IsWrite() {
			t.Fatalf("BF.CARD flags: readonly=%v retryable=%v write=%v", cmd.IsReadOnly(), cmd.IsRetryable(), cmd.IsWrite())
		}
		cc := b.BfCard().Key("bf:k").Cache()
		if cc.Slot() != slot("bf:k") {
			t.Fatalf("BF.CARD Cacheable slot = %d, want %d", cc.Slot(), slot("bf:k"))
		}
		k, ck := CacheKey(cc)
		if k != "bf:k" || ck != "BF.CARD" {
			t.Fatalf("unexpected CacheKey: key=%q cmd=%q, want (%q, %q)", k, ck, "bf:k", "BF.CARD")
		}
	})

	t.Run("BF.INFO extended options and backwards-compatible ITEMS", func(t *testing.T) {
		cases := []struct {
			name string
			cmd  Completed
			cc   Cacheable
			want []string
		}{
			{"DEFAULT", b.BfInfo().Key("bf:k").Build(), b.BfInfo().Key("bf:k").Cache(), []string{"BF.INFO", "bf:k"}},
			{"ERROR", b.BfInfo().Key("bf:k").Error().Build(), b.BfInfo().Key("bf:k").Error().Cache(), []string{"BF.INFO", "bf:k", "ERROR"}},
			{"TIGHTENING", b.BfInfo().Key("bf:k").Tightening().Build(), b.BfInfo().Key("bf:k").Tightening().Cache(), []string{"BF.INFO", "bf:k", "TIGHTENING"}},
			{"MAXSCALEDCAPACITY", b.BfInfo().Key("bf:k").Maxscaledcapacity().Build(), b.BfInfo().Key("bf:k").Maxscaledcapacity().Cache(), []string{"BF.INFO", "bf:k", "MAXSCALEDCAPACITY"}},
			{"ITEMS", b.BfInfo().Key("bf:k").Items().Build(), b.BfInfo().Key("bf:k").Items().Cache(), []string{"BF.INFO", "bf:k", "ITEMS"}},
		}
		seen := make(map[string]struct{}, len(cases))
		for _, tc := range cases {
			if !reflect.DeepEqual(tc.cmd.Commands(), tc.want) {
				t.Fatalf("%s: got %v, want %v", tc.name, tc.cmd.Commands(), tc.want)
			}
			if tc.cmd.Slot() != slot("bf:k") {
				t.Fatalf("%s: slot = %d, want %d", tc.name, tc.cmd.Slot(), slot("bf:k"))
			}
			if !tc.cmd.IsReadOnly() || !tc.cmd.IsRetryable() || tc.cmd.IsWrite() {
				t.Fatalf("%s flags: readonly=%v retryable=%v write=%v", tc.name, tc.cmd.IsReadOnly(), tc.cmd.IsRetryable(), tc.cmd.IsWrite())
			}
			k, ck := CacheKey(tc.cc)
			if k != "bf:k" || ck == "" {
				t.Fatalf("%s: unexpected CacheKey (%q, %q)", tc.name, k, ck)
			}
			if _, dup := seen[ck]; dup {
				t.Fatalf("%s: duplicate cache key %q", tc.name, ck)
			}
			seen[ck] = struct{}{}
		}
	})

	t.Run("BF.INSERT SEED TIGHTENING VALIDATESCALETO and optional ITEMS", func(t *testing.T) {
		seed := strings.Repeat("s", 32)

		// Without ITEMS (creates filter only).
		noItems := b.BfInsert().Key("bf:k").Capacity(100).Error(0.01).Expansion(2).Seed(seed).Tightening(0.5).Validatescaleto(1000).Build()
		wantNoItems := []string{"BF.INSERT", "bf:k", "CAPACITY", "100", "ERROR", "0.01", "EXPANSION", "2", "SEED", seed, "TIGHTENING", "0.5", "VALIDATESCALETO", "1000"}
		if !reflect.DeepEqual(noItems.Commands(), wantNoItems) {
			t.Fatalf("without ITEMS: got %v, want %v", noItems.Commands(), wantNoItems)
		}

		// Minimal and intermediate states without ITEMS.
		bare := b.BfInsert().Key("bf:k").Build()
		if !reflect.DeepEqual(bare.Commands(), []string{"BF.INSERT", "bf:k"}) {
			t.Fatalf("bare BF.INSERT: got %v", bare.Commands())
		}
		withNonScaling := b.BfInsert().Key("bf:k").Seed(seed).Nonscaling().Build()
		if !reflect.DeepEqual(withNonScaling.Commands(), []string{"BF.INSERT", "bf:k", "SEED", seed, "NONSCALING"}) {
			t.Fatalf("BF.INSERT SEED NONSCALING: got %v", withNonScaling.Commands())
		}

		// ITEMS keyword alone must not expose Build() (at least one item is required after ITEMS).
		if _, ok := reflect.TypeOf(BfInsertItems{}).MethodByName("Build"); ok {
			t.Fatalf("BfInsertItems unexpectedly exposes Build() without any item")
		}

		// Preserve BfInsertItems -> BfInsertItem type conversion used by valkeycompat.
		convertItems := func(v BfInsertItems) BfInsertItem { return (BfInsertItem)(v) }
		itemsBuilder := b.BfInsert().Key("bf:k").Seed(seed).Tightening(0.5).Nocreate().Nonscaling().Items()
		itemsBuilder.Item("a", "b")
		withItems := convertItems(itemsBuilder).Build()
		wantWithItems := []string{"BF.INSERT", "bf:k", "SEED", seed, "TIGHTENING", "0.5", "NOCREATE", "NONSCALING", "ITEMS", "a", "b"}
		if !reflect.DeepEqual(withItems.Commands(), wantWithItems) {
			t.Fatalf("with ITEMS: got %v, want %v", withItems.Commands(), wantWithItems)
		}

		for _, c := range []Completed{noItems, bare, withNonScaling, withItems} {
			if c.Slot() != slot("bf:k") {
				t.Fatalf("BF.INSERT %v slot = %d, want %d", c.Commands(), c.Slot(), slot("bf:k"))
			}
			if !c.IsWrite() || c.IsReadOnly() || c.IsRetryable() {
				t.Fatalf("BF.INSERT %v flags: write=%v readonly=%v retryable=%v", c.Commands(), c.IsWrite(), c.IsReadOnly(), c.IsRetryable())
			}
		}
	})

	t.Run("JSON.DEBUG DEPTH and FIELDS", func(t *testing.T) {
		depth := b.JsonDebugDepth().Key("j:k").Build()
		if !reflect.DeepEqual(depth.Commands(), []string{"JSON.DEBUG", "DEPTH", "j:k"}) {
			t.Fatalf("JSON.DEBUG DEPTH: got %v", depth.Commands())
		}
		if depth.Slot() != slot("j:k") {
			t.Fatalf("JSON.DEBUG DEPTH slot = %d, want %d", depth.Slot(), slot("j:k"))
		}
		if !depth.IsReadOnly() || !depth.IsRetryable() || depth.IsWrite() {
			t.Fatalf("JSON.DEBUG DEPTH flags: readonly=%v retryable=%v write=%v", depth.IsReadOnly(), depth.IsRetryable(), depth.IsWrite())
		}

		fieldsDefault := b.JsonDebugFields().Key("j:k").Build()
		if !reflect.DeepEqual(fieldsDefault.Commands(), []string{"JSON.DEBUG", "FIELDS", "j:k"}) {
			t.Fatalf("JSON.DEBUG FIELDS default: got %v", fieldsDefault.Commands())
		}
		if fieldsDefault.Slot() != slot("j:k") {
			t.Fatalf("JSON.DEBUG FIELDS slot = %d, want %d", fieldsDefault.Slot(), slot("j:k"))
		}
		if !fieldsDefault.IsReadOnly() || !fieldsDefault.IsRetryable() || fieldsDefault.IsWrite() {
			t.Fatalf("JSON.DEBUG FIELDS flags: readonly=%v retryable=%v write=%v", fieldsDefault.IsReadOnly(), fieldsDefault.IsRetryable(), fieldsDefault.IsWrite())
		}

		fieldsPath := b.JsonDebugFields().Key("j:k").Path("$.a").Build()
		if !reflect.DeepEqual(fieldsPath.Commands(), []string{"JSON.DEBUG", "FIELDS", "j:k", "$.a"}) {
			t.Fatalf("JSON.DEBUG FIELDS path: got %v", fieldsPath.Commands())
		}
		if fieldsPath.Slot() != slot("j:k") {
			t.Fatalf("JSON.DEBUG FIELDS path slot = %d, want %d", fieldsPath.Slot(), slot("j:k"))
		}
		if !fieldsPath.IsReadOnly() || !fieldsPath.IsRetryable() || fieldsPath.IsWrite() {
			t.Fatalf("JSON.DEBUG FIELDS path flags: readonly=%v retryable=%v write=%v", fieldsPath.IsReadOnly(), fieldsPath.IsRetryable(), fieldsPath.IsWrite())
		}

		// Key is at token index 2 ("JSON.DEBUG", "DEPTH"|"FIELDS", <key>), so client-side caching must not be exposed.
		for _, typ := range []reflect.Type{
			reflect.TypeOf(JsonDebugDepthKey{}),
			reflect.TypeOf(JsonDebugFieldsKey{}),
			reflect.TypeOf(JsonDebugFieldsPath{}),
		} {
			if _, ok := typ.MethodByName("Cache"); ok {
				t.Fatalf("%s unexpectedly exposes Cache() for a 2-word subcommand", typ.Name())
			}
		}
	})
}
