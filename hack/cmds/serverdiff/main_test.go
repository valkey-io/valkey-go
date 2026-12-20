package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const fullEmptyGen = `package main
var noRetCMDs = map[string]bool{}
var unsubCMDs = map[string]bool{}
var mtGetCMDs = map[string]bool{}
var scrRoCMDs = map[string]bool{}
var blockingCMDs = map[string]bool{}
var cacheableCMDs = map[string]bool{}
var readOnlyCMDs = map[string]bool{}
`

func TestGenName(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"GET", "get"},
		{"CLIENT LIST", "clientlist"},
		{"CLUSTER GET-SLOT-MIGRATIONS", "clustergetslotmigrations"},
		{"BF.INFO", "bfinfo"},
		{"a_b:c/d*e", "abcdalle"},
		{"~", "almost"},
		{"=", "exact"},
		{"$", "last"},
		{`""`, "empty"},
	}
	for _, tc := range cases {
		if got := genName(tc.in); got != tc.want {
			t.Errorf("genName(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestAtLeastAndParseVersion(t *testing.T) {
	cases := []struct {
		v, min string
		want   bool
	}{
		{"7.2.0", "", true},
		{"9.0.0", "9.0.0", true},
		{"9.0.1", "9.0.0", true},
		{"9.1", "9.0.9", true},
		{"8.1.13", "9.0.0", false},
		{"", "8.0.0", false},
		{"10.0.0", "9.2.2", true},
		{"9.2.0-rc1", "9.2.0", true},
		{"9.2.0+build1", "9.2.0", true},
		{"invalid", "1.0.0", false},
		{"9.-1.0", "1.0.0", false},
	}
	for _, tc := range cases {
		if got := atLeast(tc.v, tc.min); got != tc.want {
			t.Errorf("atLeast(%q, %q) = %v, want %v", tc.v, tc.min, got, tc.want)
		}
	}
}

func TestRunEndToEndAndRepoSpecs(t *testing.T) {
	dir := t.TempDir()
	// Include glob metacharacters to prove loadServer uses os.ReadDir instead of unescaped filepath.Glob.
	srvDir := filepath.Join(dir, "server[9]")
	if err := os.MkdirAll(filepath.Join(srvDir, "subdir.json"), 0o755); err != nil {
		t.Fatal(err)
	}
	serverJSON := `{
		"CLUSTER": {
			"since": "3.0.0",
			"group": "cluster"
		},
		"INFO": {
			"container": "CLUSTER",
			"since": "3.0.0",
			"group": "cluster",
			"command_flags": ["READONLY"]
		},
		"COMMAND": {
			"since": "2.8.13",
			"group": "server",
			"function": "commandCommand"
		},
		"COUNT": {
			"container": "COMMAND",
			"since": "2.8.13",
			"group": "server"
		},
		"CLIENT": {
			"since": "2.4.0",
			"group": "connection",
			"function": "clientCommand"
		},
		"LIST": {
			"container": "CLIENT",
			"since": "2.4.0",
			"group": "connection"
		},
		"XADD": {
			"since": "5.0.0",
			"group": "stream",
			"arguments": [
				{"token": "="},
				{"token": "~"},
				{"token": "*"},
				{"token": "$"},
				{"token": "\"\""},
				{"token": "STD.P"}
			]
		},
		"ROBLK": {
			"since": "9.0.0",
			"group": "stream",
			"command_flags": ["READONLY", "BLOCKING"]
		},
		"NEWCMD": {
			"since": "9.0.0",
			"group": "generic",
			"command_flags": ["WRITE"]
		},
		"INTERNALOP": {
			"since": "9.0.0",
			"group": "server",
			"doc_flags": ["SYSCMD"]
		},
		"OLDCMD": {
			"since": "7.0.0",
			"group": "generic"
		},
		"set": {
			"since": "1.0.0",
			"group": "string",
			"command_flags": ["WRITE"],
			"arguments": [
				{"token": "ifeq", "since": "9.0.0"},
				{"token": "foo bar", "since": "9.0.0"},
				{"token": "NX"},
				{"arguments": [{"token": "KEEPTTL"}]}
			]
		},
		"MGET": {
			"since": "1.0.0",
			"group": "string",
			"command_flags": ["READONLY"]
		},
		"NEWRD": {
			"since": "9.0.0",
			"group": "generic",
			"command_flags": ["READONLY"]
		},
		"NEWBLK": {
			"since": "9.0.0",
			"group": "generic",
			"command_flags": ["BLOCKING"]
		},
		"KNOWNBLK": {
			"since": "2.0.0",
			"group": "list",
			"command_flags": ["BLOCKING"]
		}
	}`
	if err := os.WriteFile(filepath.Join(srvDir, "cmds.json"), []byte(serverJSON), 0o644); err != nil {
		t.Fatal(err)
	}

	goDir := filepath.Join(dir, "go")
	if err := os.MkdirAll(goDir, 0o755); err != nil {
		t.Fatal(err)
	}
	goJSON := `{
		"SET": {
			"arguments": [
				{"command": "NX", "enum": ["foo", "bar"]},
				{"block": [{"token": "keepttl"}]},
				{"arguments": [{"enum": ["LOAD ALL"]}]}
			]
		},
		"MGET": {},
		"NEWRD": {},
		"NEWBLK": {},
		"KNOWNBLK": {},
		"ROBLK": {},
		"CLUSTER INFO": {},
		"COMMAND COUNT": {},
		"CLIENT LIST": {},
		"XADD": {
			"arguments": [
				{"enum": ["=", "~", "*", "$", "\"\"", "STD.P", "..."]}
			]
		}
	}`
	if err := os.WriteFile(filepath.Join(goDir, "commands.json"), []byte(goJSON), 0o644); err != nil {
		t.Fatal(err)
	}

	genPath := filepath.Join(dir, "gen.go")
	genSrc := `package main
var noRetCMDs = map[string]bool{}
var unsubCMDs = map[string]bool{}
var mtGetCMDs = map[string]bool{
	"mget": false,
}
var scrRoCMDs = map[string]bool{}
var blockingCMDs = map[string]bool{
	"knownblk": false,
	"roblk":    false,
}
var cacheableCMDs = map[string]bool{
	"newrd": false,
	// "commented": false,
}
var readOnlyCMDs = map[string]bool{
	"clusterinfo": false,
	"brace}key": false,
}
`
	if err := os.WriteFile(genPath, []byte(genSrc), 0o644); err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	if err := run(srvDir, filepath.Join(goDir, "*.json"), genPath, "9.0.0", &buf); err != nil {
		t.Fatalf("run: %v", err)
	}
	out := buf.String()
	for _, want := range []string{
		"# Server command spec diff (server version 9.0.0 and later)",
		"| `NEWCMD` | 9.0.0 | generic | WRITE |",
		"| `INTERNALOP` | 9.0.0 | server |  |",
		"| `SET` | `IFEQ` (9.0.0) |",
		"| `NEWRD` | `newrd` | 9.0.0 | true |",
		"| `NEWBLK` | `newblk` | 9.0.0 |",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("report missing %q:\n%s", want, out)
		}
	}
	for _, forbid := range []string{"`OLDCMD`", "`CLUSTER` |", "`CLIENT` |", "`MGET`", "`KNOWNBLK`", "`ROBLK`", "`KEEPTTL`", "`FOO`", "`BAR`"} {
		if strings.Contains(out, forbid) {
			t.Errorf("report unexpectedly contains %q:\n%s", forbid, out)
		}
	}

	// Unfiltered run must retain standalone COMMAND as missing while still excluding pure containers
	// CLUSTER/CLIENT and accepting symbolic/dotted enum tokens on XADD.
	buf.Reset()
	if err := run(srvDir, filepath.Join(goDir, "*.json"), genPath, "", &buf); err != nil {
		t.Fatalf("unfiltered run: %v", err)
	}
	allOut := buf.String()
	if !strings.Contains(allOut, "| `COMMAND` | 2.8.13 | server |  |") {
		t.Errorf("unfiltered report missing standalone COMMAND:\n%s", allOut)
	}
	for _, forbid := range []string{"`CLUSTER` |", "`CLIENT` |", "`XADD` |", "`ROBLK` |"} {
		if strings.Contains(allOut, forbid) {
			t.Errorf("unfiltered report unexpectedly contains %q:\n%s", forbid, allOut)
		}
	}

	// Verify real repo hack/cmds/*.json and hack/cmds/gen.go parse cleanly with zero errors.
	buf.Reset()
	if err := run(srvDir, filepath.Join("..", "*.json"), filepath.Join("..", "gen.go"), "", &buf); err != nil {
		t.Fatalf("run against real hack/cmds: %v", err)
	}
	if !strings.Contains(buf.String(), "Server command spec diff (all versions)") {
		t.Fatalf("unexpected real-repo report header: %s", buf.String()[:min(120, buf.Len())])
	}
}

func TestRunErrorsAndEmptySections(t *testing.T) {
	dir := t.TempDir()
	srvDir := filepath.Join(dir, "srv")
	if err := os.MkdirAll(srvDir, 0o755); err != nil {
		t.Fatal(err)
	}
	goFile := filepath.Join(dir, "go.json")
	genFile := filepath.Join(dir, "gen.go")

	if err := run(srvDir, goFile, genFile, "v9.0", &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "invalid -since") {
		t.Fatalf("invalid -since: got %v", err)
	}
	if err := run(srvDir, goFile, genFile, "", &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "no *.json") {
		t.Fatalf("empty server dir: got %v", err)
	}

	if err := os.WriteFile(filepath.Join(srvDir, "bad.json"), []byte("{"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := run(srvDir, goFile, genFile, "", &bytes.Buffer{}); err == nil {
		t.Fatalf("expected JSON parse error for server spec")
	}

	if err := os.WriteFile(filepath.Join(srvDir, "bad.json"), []byte(`{"PING":{"since":"1.0.0","group":"connection"}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := run(srvDir, filepath.Join(dir, "missing*.json"), genFile, "", &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "no files match") {
		t.Fatalf("missing go glob: got %v", err)
	}
	if err := run(srvDir, srvDir, genFile, "", &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "is a directory") {
		t.Fatalf("directory passed as -cmds: got %v", err)
	}

	if err := os.WriteFile(goFile, []byte("{"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := run(srvDir, goFile, genFile, "", &bytes.Buffer{}); err == nil {
		t.Fatalf("expected JSON parse error for go spec")
	}

	if err := os.WriteFile(goFile, []byte(`{"PING":{}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := run(srvDir, goFile, genFile, "", &bytes.Buffer{}); err == nil {
		t.Fatalf("expected missing gen.go error")
	}

	if err := os.WriteFile(genFile, []byte("package main\nvar readOnlyCMDs = map[string]bool{}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := run(srvDir, goFile, genFile, "", &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "noRetCMDs not found") {
		t.Fatalf("missing map error: got %v", err)
	}

	if err := os.WriteFile(genFile, []byte(fullEmptyGen), 0o644); err != nil {
		t.Fatal(err)
	}
	// Duplicate raw keys within one JSON file (server and go) and duplicate normalized server
	// commands across files must all be rejected rather than silently collapsed.
	for name, content := range map[string]string{
		"srv_dup_same_file": `{"PING":{"since":"1.0.0"},"PING":{"since":"2.0.0"}}`,
		"srv_non_object":    `[]`,
		"srv_trailing":      `{"PING":{"since":"1.0.0"}} {}`,
	} {
		tmpSrv := t.TempDir()
		if err := os.WriteFile(filepath.Join(tmpSrv, "cmds.json"), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := run(tmpSrv, goFile, genFile, "", &bytes.Buffer{}); err == nil {
			t.Fatalf("%s: expected error, got nil", name)
		}
	}
	tmpSrv := t.TempDir()
	if err := os.WriteFile(filepath.Join(tmpSrv, "a.json"), []byte(`{"PING":{"since":"1.0.0"}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tmpSrv, "b.json"), []byte(`{"ping":{"since":"2.0.0"}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := run(tmpSrv, goFile, genFile, "", &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "duplicate command") {
		t.Fatalf("duplicate normalized server command across files: got %v", err)
	}
	dupSameGo := filepath.Join(dir, "same_dup.json")
	if err := os.WriteFile(dupSameGo, []byte(`{"PING":{},"PING":{}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := run(srvDir, dupSameGo, genFile, "", &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "duplicate command key") {
		t.Fatalf("duplicate raw go command in one file: got %v", err)
	}
	if err := os.Remove(dupSameGo); err != nil {
		t.Fatal(err)
	}
	// Duplicate command across go spec files must error instead of silently overwriting.
	dupFile := filepath.Join(dir, "go_dup.json")
	if err := os.WriteFile(dupFile, []byte(`{"ping":{}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := run(srvDir, filepath.Join(dir, "go*.json"), genFile, "", &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "duplicate command") {
		t.Fatalf("duplicate go command: got %v", err)
	}
	if err := os.Remove(dupFile); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := run(srvDir, goFile, genFile, "", &buf); err != nil {
		t.Fatalf("clean run: %v", err)
	}
	if got := strings.Count(buf.String(), "None.\n"); got != 5 {
		t.Fatalf("expected 5 empty sections, got %d:\n%s", got, buf.String())
	}

	// Verify write error propagation across report/section.
	for i := range 3 {
		if err := run(srvDir, goFile, genFile, "", &failAfterWriter{failAt: i}); err == nil {
			t.Fatalf("expected write error at write #%d", i)
		}
	}
}

type failAfterWriter struct {
	count  int
	failAt int
}

func (w *failAfterWriter) Write(p []byte) (int, error) {
	if w.count >= w.failAt {
		return 0, os.ErrClosed
	}
	w.count++
	return len(p), nil
}
