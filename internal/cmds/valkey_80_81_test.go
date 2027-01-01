package cmds

import (
	"reflect"
	"testing"
)

func TestValkey80And81BuildersAndFlags(t *testing.T) {
	b := NewBuilder(InitSlot)

	t.Run("SENTINEL 8.0 primary aliases", func(t *testing.T) {
		cases := []struct {
			cmd  Completed
			want []string
		}{
			{b.SentinelPrimary().Primary("mymaster").Build(), []string{"SENTINEL", "PRIMARY", "mymaster"}},
			{b.SentinelPrimaries().Build(), []string{"SENTINEL", "PRIMARIES"}},
			{b.SentinelGetPrimaryAddrByName().Primary("mymaster").Build(), []string{"SENTINEL", "GET-PRIMARY-ADDR-BY-NAME", "mymaster"}},
		}
		for _, tc := range cases {
			if !reflect.DeepEqual(tc.cmd.Commands(), tc.want) {
				t.Fatalf("got %v, want %v", tc.cmd.Commands(), tc.want)
			}
			if tc.cmd.Slot() != InitSlot {
				t.Fatalf("%v slot = %d, want InitSlot (%d)", tc.want, tc.cmd.Slot(), InitSlot)
			}
			if !tc.cmd.IsWrite() || tc.cmd.IsReadOnly() || tc.cmd.IsRetryable() {
				t.Fatalf("%v flags: write=%v readonly=%v retryable=%v", tc.want, tc.cmd.IsWrite(), tc.cmd.IsReadOnly(), tc.cmd.IsRetryable())
			}
		}
	})

	t.Run("BITCOUNT 8.0 start without end", func(t *testing.T) {
		startOnly := b.Bitcount().Key("bk").Start(1).Build()
		if !reflect.DeepEqual(startOnly.Commands(), []string{"BITCOUNT", "bk", "1"}) {
			t.Fatalf("got %v, want [BITCOUNT bk 1]", startOnly.Commands())
		}
		if startOnly.Slot() != slot("bk") {
			t.Fatalf("slot = %d, want %d", startOnly.Slot(), slot("bk"))
		}
		if !startOnly.IsReadOnly() || !startOnly.IsRetryable() || startOnly.IsWrite() {
			t.Fatalf("flags: readonly=%v retryable=%v write=%v", startOnly.IsReadOnly(), startOnly.IsRetryable(), startOnly.IsWrite())
		}
		k1, ck1 := CacheKey(b.Bitcount().Key("bk").Start(1).Cache())
		k2, ck2 := CacheKey(b.Bitcount().Key("bk").Start(1).End(2).Cache())
		if k1 != "bk" || k2 != "bk" || ck1 == "" || ck1 == ck2 {
			t.Fatalf("unexpected CacheKeys: (%q,%q) vs (%q,%q)", k1, ck1, k2, ck2)
		}

		// Preserve existing exported BitcountIndexEnd / BitcountIndexIndexUnit{Byte,Bit} types.
		checkEnd := func(v BitcountIndexEnd) BitcountIndexEnd { return v }
		withEnd := checkEnd(b.Bitcount().Key("bk").Start(1).End(2)).Bit().Build()
		if !reflect.DeepEqual(withEnd.Commands(), []string{"BITCOUNT", "bk", "1", "2", "BIT"}) {
			t.Fatalf("withEnd: got %v", withEnd.Commands())
		}
	})

	t.Run("BGSAVE 8.1 CANCEL preserving BgsaveSchedule", func(t *testing.T) {
		cancelCmd := b.Bgsave().Cancel().Build()
		if !reflect.DeepEqual(cancelCmd.Commands(), []string{"BGSAVE", "CANCEL"}) {
			t.Fatalf("got %v, want [BGSAVE CANCEL]", cancelCmd.Commands())
		}
		if cancelCmd.Slot() != InitSlot || !cancelCmd.IsWrite() || cancelCmd.IsReadOnly() || cancelCmd.IsRetryable() {
			t.Fatalf("BGSAVE CANCEL slot=%d write=%v readonly=%v retryable=%v", cancelCmd.Slot(), cancelCmd.IsWrite(), cancelCmd.IsReadOnly(), cancelCmd.IsRetryable())
		}
		checkSched := func(v BgsaveSchedule) BgsaveSchedule { return v }
		schedCmd := checkSched(b.Bgsave().Schedule()).Build()
		if !reflect.DeepEqual(schedCmd.Commands(), []string{"BGSAVE", "SCHEDULE"}) {
			t.Fatalf("got %v, want [BGSAVE SCHEDULE]", schedCmd.Commands())
		}
		if _, ok := reflect.TypeOf(BgsaveSchedule{}).MethodByName("Cancel"); ok {
			t.Fatalf("BgsaveSchedule unexpectedly exposes Cancel()")
		}
	})

	t.Run("COMMANDLOG 8.1 GET LEN RESET", func(t *testing.T) {
		cases := []struct {
			cmd      Completed
			want     []string
			readOnly bool
		}{
			{b.CommandlogGet().Count(10).Slow().Build(), []string{"COMMANDLOG", "GET", "10", "slow"}, true},
			{b.CommandlogGet().Count(5).LargeRequest().Build(), []string{"COMMANDLOG", "GET", "5", "large-request"}, true},
			{b.CommandlogGet().Count(5).LargeReply().Build(), []string{"COMMANDLOG", "GET", "5", "large-reply"}, true},
			{b.CommandlogLen().Slow().Build(), []string{"COMMANDLOG", "LEN", "slow"}, true},
			{b.CommandlogLen().LargeRequest().Build(), []string{"COMMANDLOG", "LEN", "large-request"}, true},
			{b.CommandlogLen().LargeReply().Build(), []string{"COMMANDLOG", "LEN", "large-reply"}, true},
			{b.CommandlogReset().Slow().Build(), []string{"COMMANDLOG", "RESET", "slow"}, false},
			{b.CommandlogReset().LargeRequest().Build(), []string{"COMMANDLOG", "RESET", "large-request"}, false},
			{b.CommandlogReset().LargeReply().Build(), []string{"COMMANDLOG", "RESET", "large-reply"}, false},
		}
		for _, tc := range cases {
			if !reflect.DeepEqual(tc.cmd.Commands(), tc.want) {
				t.Fatalf("got %v, want %v", tc.cmd.Commands(), tc.want)
			}
			if tc.cmd.Slot() != InitSlot {
				t.Fatalf("%v slot = %d, want InitSlot (%d)", tc.want, tc.cmd.Slot(), InitSlot)
			}
			if tc.readOnly {
				if !tc.cmd.IsReadOnly() || !tc.cmd.IsRetryable() || tc.cmd.IsWrite() {
					t.Fatalf("%v flags: readonly=%v retryable=%v write=%v; want readonly+retryable", tc.want, tc.cmd.IsReadOnly(), tc.cmd.IsRetryable(), tc.cmd.IsWrite())
				}
			} else if !tc.cmd.IsWrite() || tc.cmd.IsReadOnly() || tc.cmd.IsRetryable() {
				t.Fatalf("%v flags: write=%v readonly=%v retryable=%v; want write-only", tc.want, tc.cmd.IsWrite(), tc.cmd.IsReadOnly(), tc.cmd.IsRetryable())
			}
		}
		// CommandlogGet requires Count(...) before Build() or selecting a log type.
		getType := reflect.TypeOf(CommandlogGet{})
		for _, m := range []string{"Build", "Slow", "LargeRequest", "LargeReply"} {
			if _, ok := getType.MethodByName(m); ok {
				t.Fatalf("CommandlogGet unexpectedly exposes %s() before Count()", m)
			}
		}
		// All three require an explicit log type before Build().
		for _, typ := range []reflect.Type{
			reflect.TypeOf(CommandlogGetCount{}),
			reflect.TypeOf(CommandlogLen{}),
			reflect.TypeOf(CommandlogReset{}),
		} {
			if _, ok := typ.MethodByName("Build"); ok {
				t.Fatalf("%s unexpectedly exposes Build() without log type", typ.Name())
			}
		}
	})

	t.Run("CLIENT IMPORT-SOURCE, KILL multi-ID, and LIST TYPE/NOT-TYPE PRIMARY", func(t *testing.T) {
		onCmd := b.ClientImportSource().On().Build()
		offCmd := b.ClientImportSource().Off().Build()
		if !reflect.DeepEqual(onCmd.Commands(), []string{"CLIENT", "IMPORT-SOURCE", "ON"}) {
			t.Fatalf("ON: got %v", onCmd.Commands())
		}
		if !reflect.DeepEqual(offCmd.Commands(), []string{"CLIENT", "IMPORT-SOURCE", "OFF"}) {
			t.Fatalf("OFF: got %v", offCmd.Commands())
		}
		for _, cmd := range []Completed{onCmd, offCmd} {
			if cmd.Slot() != InitSlot || !cmd.IsWrite() || cmd.IsReadOnly() || cmd.IsRetryable() {
				t.Fatalf("%v slot=%d write=%v readonly=%v retryable=%v", cmd.Commands(), cmd.Slot(), cmd.IsWrite(), cmd.IsReadOnly(), cmd.IsRetryable())
			}
		}
		if _, ok := reflect.TypeOf(ClientImportSource{}).MethodByName("Build"); ok {
			t.Fatalf("ClientImportSource unexpectedly exposes Build() without ON/OFF")
		}

		// Preserve exact existing ClientKill.Id and ClientKillIpPort.Id signatures.
		var _ func(ClientKill, int64) ClientKillId = ClientKill.Id
		var _ func(ClientKillIpPort, int64) ClientKillId = ClientKillIpPort.Id

		killCases := []struct {
			cmd  Completed
			want []string
		}{
			{b.ClientKill().Id(11).Build(), []string{"CLIENT", "KILL", "ID", "11"}},
			{b.ClientKill().Id(11).ClientId().Build(), []string{"CLIENT", "KILL", "ID", "11"}},
			{b.ClientKill().Id(11).ClientId(12, 13).Build(), []string{"CLIENT", "KILL", "ID", "11", "12", "13"}},
			{b.ClientKill().Id(11).ClientId(12).ClientId(13).Build(), []string{"CLIENT", "KILL", "ID", "11", "12", "13"}},
			{b.ClientKill().IpPort("127.0.0.1:6379").Id(11).ClientId(12).Build(), []string{"CLIENT", "KILL", "127.0.0.1:6379", "ID", "11", "12"}},
		}
		for _, tc := range killCases {
			if !reflect.DeepEqual(tc.cmd.Commands(), tc.want) {
				t.Fatalf("got %v, want %v", tc.cmd.Commands(), tc.want)
			}
			if tc.cmd.Slot() != InitSlot || !tc.cmd.IsWrite() || tc.cmd.IsReadOnly() || tc.cmd.IsRetryable() {
				t.Fatalf("%v slot=%d write=%v readonly=%v retryable=%v", tc.want, tc.cmd.Slot(), tc.cmd.IsWrite(), tc.cmd.IsReadOnly(), tc.cmd.IsRetryable())
			}
		}

		listType := b.ClientList().TypePrimary().Build()
		listNotType := b.ClientList().NotTypePrimary().Build()
		if !reflect.DeepEqual(listType.Commands(), []string{"CLIENT", "LIST", "TYPE", "PRIMARY"}) {
			t.Fatalf("listType: got %v", listType.Commands())
		}
		if !reflect.DeepEqual(listNotType.Commands(), []string{"CLIENT", "LIST", "NOT-TYPE", "PRIMARY"}) {
			t.Fatalf("listNotType: got %v", listNotType.Commands())
		}
		for _, cmd := range []Completed{listType, listNotType} {
			if cmd.Slot() != InitSlot || !cmd.IsWrite() || cmd.IsReadOnly() || cmd.IsRetryable() {
				t.Fatalf("%v slot=%d write=%v readonly=%v retryable=%v", cmd.Commands(), cmd.Slot(), cmd.IsWrite(), cmd.IsReadOnly(), cmd.IsRetryable())
			}
		}
	})
}
