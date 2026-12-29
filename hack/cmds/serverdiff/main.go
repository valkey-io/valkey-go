// Command serverdiff compares the command specs of a Valkey server release with
// the specs that valkey-go generates its command builders from.
//
// It reads the server's src/commands/*.json, valkey-go's hack/cmds/*.json and the
// command classification lists at the end of hack/cmds/gen.go, and prints a
// Markdown report of:
//
//   - server commands that have no builder;
//   - argument tokens the server accepts that a builder lacks;
//   - commands the server flags READONLY that are not classified as read-only;
//   - commands the server flags BLOCKING that are not marked as blocking.
//
// Run it from the repository root against a checkout of valkey-io/valkey:
//
//	go run ./hack/cmds/serverdiff -server ../valkey/src/commands
//	go run ./hack/cmds/serverdiff -server ../valkey/src/commands -since 9.0.0
//
// The report is a starting point for a server sync, not a verdict:
//
//   - some server commands are internal (replication, cluster bus) and marked SYSCMD;
//   - some flags are handled elsewhere in valkey-go (for example XREAD/XREADGROUP's BLOCK option);
//   - module specs using module_since or acl_categories, non-token positional
//     arguments, and tokens reused at another scope are not modeled here.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

type serverArg struct {
	Token     string      `json:"token"`
	Since     string      `json:"since"`
	Arguments []serverArg `json:"arguments"`
}

type serverCmd struct {
	Group        string      `json:"group"`
	Since        string      `json:"since"`
	Container    string      `json:"container"`
	CommandFlags []string    `json:"command_flags"`
	DocFlags     []string    `json:"doc_flags"`
	Arguments    []serverArg `json:"arguments"`
}

type goArg struct {
	Command   string   `json:"command"`
	Token     string   `json:"token"`
	Enum      []string `json:"enum"`
	Block     []goArg  `json:"block"`
	Arguments []goArg  `json:"arguments"`
}

type goCmd struct {
	Arguments []goArg `json:"arguments"`
}

type argToken struct {
	Name  string
	Since string
}

type command struct {
	Name     string
	Spec     serverCmd
	Tokens   []argToken
	Internal bool
}

var (
	versionRe   = regexp.MustCompile(`^\d+(?:\.\d+){0,2}$`)
	wordRe      = regexp.MustCompile(`^[A-Z][A-Z0-9_\-.]*$`)
	genReplacer = strings.NewReplacer("-", " ", "_", " ", ":", " ", "/", " ", ".", " ", "*", "all")
	roListNames = []string{"readOnlyCMDs", "noRetCMDs", "unsubCMDs", "mtGetCMDs", "scrRoCMDs"}
	reqListAll  = []string{"readOnlyCMDs", "noRetCMDs", "unsubCMDs", "mtGetCMDs", "scrRoCMDs", "blockingCMDs", "cacheableCMDs"}
	// literalEnumTokens lists non-alphabetic pure tokens used in hack/cmds enum fields.
	literalEnumTokens = map[string]bool{"=": true, "~": true, "*": true, "$": true, `""`: true}
	// standaloneContainers are commands that have subcommands (container entries) yet are also
	// executable on their own (unlike pure containers such as CLUSTER or CLIENT).
	standaloneContainers = map[string]bool{"COMMAND": true}
)

func main() {
	server := flag.String("server", "", "path to the server's src/commands directory (required)")
	cmdsGlob := flag.String("cmds", "hack/cmds/*.json", "glob of valkey-go command spec files")
	genFile := flag.String("gen", "hack/cmds/gen.go", "path to valkey-go's hack/cmds/gen.go")
	since := flag.String("since", "", "only report commands and tokens added in this server version or later, e.g. 9.0.0")
	flag.Parse()
	if *server == "" {
		flag.Usage()
		os.Exit(2)
	}
	if err := run(*server, *cmdsGlob, *genFile, *since, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "serverdiff:", err)
		os.Exit(1)
	}
}

func run(serverDir, cmdsGlob, genFile, since string, w io.Writer) error {
	if since != "" && !versionRe.MatchString(since) {
		return fmt.Errorf("invalid -since version %q (expected e.g. 9.0 or 9.0.0)", since)
	}
	srv, err := loadServer(serverDir)
	if err != nil {
		return err
	}
	have, err := loadGo(cmdsGlob)
	if err != nil {
		return err
	}
	lists, err := loadLists(genFile)
	if err != nil {
		return err
	}
	return report(w, srv, have, lists, since)
}

func decodeCommandMap[T any](raw []byte) (map[string]T, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if d, ok := tok.(json.Delim); !ok || d != '{' {
		return nil, fmt.Errorf("expected JSON object, got %v", tok)
	}
	out := map[string]T{}
	for dec.More() {
		kt, err := dec.Token()
		if err != nil {
			return nil, err
		}
		key, ok := kt.(string)
		if !ok {
			return nil, fmt.Errorf("expected string key, got %v", kt)
		}
		if _, exists := out[key]; exists {
			return nil, fmt.Errorf("duplicate command key %q", key)
		}
		var v T
		if err := dec.Decode(&v); err != nil {
			return nil, err
		}
		out[key] = v
	}
	if _, err := dec.Token(); err != nil {
		return nil, err
	}
	if extra, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("unexpected trailing token %v (err=%v)", extra, err)
	}
	return out, nil
}

func loadServer(dir string) (map[string]command, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	cmds := map[string]command{}
	containers := map[string]bool{}
	found := 0
	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != ".json" {
			continue
		}
		found++
		f := filepath.Join(dir, e.Name())
		raw, err := os.ReadFile(f)
		if err != nil {
			return nil, err
		}
		m, err := decodeCommandMap[serverCmd](raw)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", f, err)
		}
		for k, c := range m {
			name := strings.ToUpper(k)
			if c.Container != "" {
				container := strings.ToUpper(c.Container)
				name = container + " " + name
				containers[container] = true
			}
			if _, exists := cmds[name]; exists {
				return nil, fmt.Errorf("%s: duplicate command %q", f, name)
			}
			cmds[name] = command{
				Name:     name,
				Spec:     c,
				Tokens:   serverTokens(c.Arguments, c.Since),
				Internal: slices.Contains(c.DocFlags, "SYSCMD"),
			}
		}
	}
	if found == 0 {
		return nil, fmt.Errorf("no *.json files in %s", dir)
	}
	for name := range containers {
		if standaloneContainers[name] {
			continue
		}
		delete(cmds, name) // exclude container-only definitions such as CLUSTER or CLIENT
	}
	return cmds, nil
}

func serverTokens(args []serverArg, since string) (out []argToken) {
	for _, a := range args {
		s := since
		if a.Since != "" {
			s = a.Since
		}
		for _, w := range strings.Fields(a.Token) {
			out = append(out, argToken{Name: strings.ToUpper(w), Since: s})
		}
		out = append(out, serverTokens(a.Arguments, s)...)
	}
	return out
}

func loadGo(glob string) (map[string]map[string]bool, error) {
	files, err := filepath.Glob(glob)
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("no files match %s", glob)
	}
	have := map[string]map[string]bool{}
	for _, f := range files {
		info, err := os.Stat(f)
		if err != nil {
			return nil, err
		}
		if info.IsDir() {
			return nil, fmt.Errorf("%s is a directory (pass a glob such as %s)", f, filepath.Join(f, "*.json"))
		}
		raw, err := os.ReadFile(f)
		if err != nil {
			return nil, err
		}
		m, err := decodeCommandMap[goCmd](raw)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", f, err)
		}
		for k, c := range m {
			name := strings.ToUpper(k)
			if _, exists := have[name]; exists {
				return nil, fmt.Errorf("%s: duplicate command %q", f, name)
			}
			toks := map[string]bool{}
			goTokens(c.Arguments, toks)
			have[name] = toks
		}
	}
	return have, nil
}

func goTokens(args []goArg, out map[string]bool) {
	for _, a := range args {
		for _, s := range []string{a.Command, a.Token} {
			for _, w := range strings.Fields(s) {
				out[strings.ToUpper(w)] = true
			}
		}
		for _, e := range a.Enum {
			for _, w := range strings.Fields(e) {
				u := strings.ToUpper(w)
				if literalEnumTokens[u] || wordRe.MatchString(u) {
					out[u] = true
				}
			}
		}
		goTokens(a.Block, out)
		goTokens(a.Arguments, out)
	}
}

// loadLists parses gen.go and extracts the string keys of each classification map.
func loadLists(path string) (map[string]map[string]bool, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, nil, 0)
	if err != nil {
		return nil, err
	}
	lists := map[string]map[string]bool{}
	for _, decl := range file.Decls {
		gd, ok := decl.(*ast.GenDecl)
		if !ok || gd.Tok != token.VAR {
			continue
		}
		for _, spec := range gd.Specs {
			vs, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			for i, ident := range vs.Names {
				if !strings.HasSuffix(ident.Name, "CMDs") || i >= len(vs.Values) {
					continue
				}
				cl, ok := vs.Values[i].(*ast.CompositeLit)
				if !ok {
					continue
				}
				set := map[string]bool{}
				for _, elt := range cl.Elts {
					kv, ok := elt.(*ast.KeyValueExpr)
					if !ok {
						continue
					}
					lit, ok := kv.Key.(*ast.BasicLit)
					if !ok || lit.Kind != token.STRING {
						continue
					}
					key, err := strconv.Unquote(lit.Value)
					if err != nil {
						return nil, fmt.Errorf("%s: invalid string key %s: %w", path, lit.Value, err)
					}
					set[key] = true
				}
				lists[ident.Name] = set
			}
		}
	}
	for _, want := range reqListAll {
		if _, ok := lists[want]; !ok {
			return nil, fmt.Errorf("%s not found in %s", want, path)
		}
	}
	return lists, nil
}

// genName mirrors name() in gen.go, lower-cased, which is how the lists are keyed.
func genName(s string) string {
	switch s {
	case "~":
		return "almost"
	case "=":
		return "exact"
	case "$":
		return "last"
	case `""`:
		return "empty"
	}
	var b strings.Builder
	for _, p := range strings.Split(genReplacer.Replace(s), " ") {
		b.WriteString(strings.ToLower(p))
	}
	return b.String()
}

// isReadOnlyClassified reports whether key g carries the readonly flag in
// internal/cmds/cmds.go via readOnlyCMDs or another tag that embeds readonly.
func isReadOnlyClassified(lists map[string]map[string]bool, g string) bool {
	for _, name := range roListNames {
		if lists[name][g] {
			return true
		}
	}
	return false
}

// atLeast reports whether version v >= min. Empty min matches everything.
func atLeast(v, min string) bool {
	if min == "" {
		return true
	}
	a, b := parseVersion(v), parseVersion(min)
	for i := range 3 {
		if a[i] != b[i] {
			return a[i] > b[i]
		}
	}
	return true
}

func parseVersion(v string) (out [3]int) {
	core, _, _ := strings.Cut(v, "-")
	core, _, _ = strings.Cut(core, "+")
	for i, p := range strings.SplitN(core, ".", 3) {
		n, err := strconv.Atoi(p)
		if err != nil || n < 0 {
			return [3]int{}
		}
		out[i] = n
	}
	return out
}

func report(w io.Writer, srv map[string]command, have map[string]map[string]bool, lists map[string]map[string]bool, since string) error {
	names := make([]string, 0, len(srv))
	for n := range srv {
		names = append(names, n)
	}
	slices.Sort(names)

	var missing, internal, tokens, readonly, blocking []string
	for _, n := range names {
		c := srv[n]
		inScope := atLeast(c.Spec.Since, since)
		toks, ok := have[n]
		if !ok {
			if !inScope {
				continue
			}
			line := fmt.Sprintf("| `%s` | %s | %s | %s |", n, c.Spec.Since, c.Spec.Group, strings.Join(c.Spec.CommandFlags, ", "))
			if c.Internal {
				internal = append(internal, line)
			} else {
				missing = append(missing, line)
			}
			continue
		}
		var lack []string
		seen := map[string]bool{}
		for _, t := range c.Tokens {
			if toks[t.Name] || seen[t.Name] || !atLeast(t.Since, since) {
				continue
			}
			seen[t.Name] = true
			lack = append(lack, fmt.Sprintf("`%s` (%s)", t.Name, t.Since))
		}
		if len(lack) > 0 {
			tokens = append(tokens, fmt.Sprintf("| `%s` | %s |", n, strings.Join(lack, ", ")))
		}
		g := genName(n)
		isBlk := lists["blockingCMDs"][g]
		// Skip readOnlyCMDs warning if already in blockingCMDs: rootCf() panics on map collisions.
		if inScope && slices.Contains(c.Spec.CommandFlags, "READONLY") && !isReadOnlyClassified(lists, g) && !isBlk {
			readonly = append(readonly, fmt.Sprintf("| `%s` | `%s` | %s | %t |", n, g, c.Spec.Since, lists["cacheableCMDs"][g]))
		}
		if inScope && slices.Contains(c.Spec.CommandFlags, "BLOCKING") && !isBlk {
			blocking = append(blocking, fmt.Sprintf("| `%s` | `%s` | %s |", n, g, c.Spec.Since))
		}
	}

	scope := "all versions"
	if since != "" {
		scope = "server version " + since + " and later"
	}
	if _, err := fmt.Fprintf(w, "# Server command spec diff (%s)\n\n", scope); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "Server commands: %d. valkey-go command specs: %d.\n\n", len(srv), len(have)); err != nil {
		return err
	}
	sections := []struct {
		title  string
		header string
		rows   []string
	}{
		{"Server commands with no builder", "| Command | Since | Group | Flags |\n| --- | --- | --- | --- |", missing},
		{"Internal server commands with no builder (SYSCMD, usually fine)", "| Command | Since | Group | Flags |\n| --- | --- | --- | --- |", internal},
		{"Argument tokens the server accepts that the builder lacks", "| Command | Missing tokens (since) |\n| --- | --- |", tokens},
		{"READONLY on the server but missing from readOnlyCMDs", "| Command | List key | Since | In cacheableCMDs |\n| --- | --- | --- | --- |", readonly},
		{"BLOCKING on the server but missing from blockingCMDs", "| Command | List key | Since |\n| --- | --- | --- |", blocking},
	}
	for _, s := range sections {
		if err := section(w, s.title, s.header, s.rows); err != nil {
			return err
		}
	}
	return nil
}

func section(w io.Writer, title, header string, rows []string) error {
	if _, err := fmt.Fprintf(w, "## %s (%d)\n\n", title, len(rows)); err != nil {
		return err
	}
	if len(rows) == 0 {
		_, err := fmt.Fprintf(w, "None.\n\n")
		return err
	}
	if _, err := fmt.Fprintln(w, header); err != nil {
		return err
	}
	for _, r := range rows {
		if _, err := fmt.Fprintln(w, r); err != nil {
			return err
		}
	}
	_, err := fmt.Fprintln(w)
	return err
}
