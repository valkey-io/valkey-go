package cmds

import (
	"reflect"
	"testing"
)

// execConditions is the builder after EXEC or after a complete condition, where any condition can come next.
type execConditions interface {
	Ifeq(key string) ExecIfeqIfeq
	Ifne(key string) ExecIfneIfne
	Nx(key string) ExecNx
	Xx(key string) ExecXx
	Build() Completed
}

func TestExecBuildsMultipleConditions(t *testing.T) {
	conditions := []struct {
		words []string
		add   func(c execConditions) execConditions
	}{
		{[]string{"IFEQ", "{t}a", "1"}, func(c execConditions) execConditions { return c.Ifeq("{t}a").Value("1") }},
		{[]string{"IFNE", "{t}b", "2"}, func(c execConditions) execConditions { return c.Ifne("{t}b").Value("2") }},
		{[]string{"NX", "{t}c"}, func(c execConditions) execConditions { return c.Nx("{t}c") }},
		{[]string{"XX", "{t}d"}, func(c execConditions) execConditions { return c.Xx("{t}d") }},
	}
	for _, ks := range []uint16{InitSlot, NoSlot} {
		for _, first := range conditions {
			for _, second := range conditions {
				cmd := second.add(first.add(NewBuilder(ks).Exec())).Build()
				want := append(append([]string{"EXEC"}, first.words...), second.words...)
				if got := cmd.Commands(); !reflect.DeepEqual(got, want) {
					t.Fatalf("unexpected command: got %v want %v", got, want)
				}
				if got, want := cmd.Slot(), slot("{t}")|ks&NoSlot; got != want {
					t.Fatalf("%v: unexpected slot %v, want %v", cmd.Commands(), got, want)
				}
			}
		}
	}
}
