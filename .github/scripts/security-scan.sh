#!/usr/bin/env bash
# security-scan.sh: runs five security scanners on a valkey-go checkout and saves one log per scanner.
#
# Usage:   bash .github/scripts/security-scan.sh <valkey-go folder> <output folder>
# Example: bash .github/scripts/security-scan.sh . /tmp/valkey-scan-logs
#
# For each scanner it prints what it checks, the type of check, the result for each module, and where
# its log is. It ends with a short summary, and saves everything it prints as summary.txt in the
# output folder.
#
# Needs bash 4 or later, plus Go, staticcheck, gosec, govulncheck and osv-scanner on your PATH, and
# internet access for govulncheck and osv-scanner (they download vulnerability data). jq is optional:
# with it, the OSV-Scanner step lists the advisories for each module. CodeQL is slower, so it's run
# separately; see docs/security-scanning.md. The script only reads the valkey-go folder.

# Stop at once if this isn't bash 4 or later (for example, if it was started with 'dash' or an old bash).
# The check runs in a subshell, so other shells only fail inside it and then print the message.
if ! (eval '[[ ${BASH_VERSINFO[0]} -ge 4 ]]') 2>/dev/null; then
  echo "This script needs bash 4 or later. Run it as: bash $0 <valkey-go folder> <output folder>" >&2
  exit 2
fi

set -u
if [ $# -ne 2 ]; then
  echo "usage: bash $0 <valkey-go folder> <output folder>" >&2
  exit 2
fi
if ! command -v go >/dev/null 2>&1; then
  echo "Go is not installed or not on your PATH (see docs/security-scanning.md)" >&2
  exit 1
fi
REPO=$(cd "$1" && pwd) || exit 1
REPO_REAL=$(cd "$REPO" && pwd -P) # the same folder, with symbolic links resolved

# Every folder with its own go.mod is a separate Go module: ".", "./mock", "./om", ...
# Folders named testdata or vendor are skipped, as the go command does.
mapfile -t MODULES < <(cd "$REPO" && find . -name go.mod -not -path "./.git/*" -not -path "*/testdata/*" \
  -not -path "*/vendor/*" -exec dirname {} \; 2>/dev/null | sort)
MODULE_COUNT=${#MODULES[@]}
if [ "$MODULE_COUNT" -eq 0 ]; then
  echo "No go.mod file was found in $REPO, so there is nothing to scan." >&2
  exit 1
fi

mkdir -p "$2" && OUT=$(cd "$2" && pwd) || exit 1
COMMIT=$(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo unknown)
SUMMARY="$OUT/summary.txt"
: > "$SUMMARY"
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

# ---- Helpers. Everything printed on screen is also added to summary.txt. ----
say() { printf '%s\n' "$*" | tee -a "$SUMMARY"; }
row() { printf '      %-26s %s\n' "$1" "$2" | tee -a "$SUMMARY"; } # one result: module name, result
modname() { if [ "$1" = . ]; then echo "valkey-go (root)"; else echo "${1#./}"; fi; }
count() { if [ "$1" -eq 1 ]; then echo "1 $2"; else echo "$1 $3"; fi; } # count 2 warning warnings -> "2 warnings"
loghead() { # the first two lines of every log
  echo "# command: $1"
  echo "# valkey-go commit $COMMIT, $(go version), $(date -u +%Y-%m-%dT%H:%M:%SZ)"
}
installed() {
  command -v "$1" >/dev/null 2>&1 && return 0
  say "      Skipped: $1 is not installed (see docs/security-scanning.md)"
  return 1
}
no_internet() { grep -qE "dial tcp|no such host|lookup " <<< "$1"; }
declare -A IS_MODULE # module keys: "." for the root, "mock", "valkeygcp/examples", ...
for d in "${MODULES[@]}"; do IS_MODULE["${d#./}"]=1; done
VET_RES=skipped SC_RES=skipped GOSEC_RES=skipped VULN_RES=skipped OSV_RES=skipped

say "valkey-go security scan"
say "  Code:    $REPO (commit $COMMIT)"
say "  Logs:    $OUT"
say "  Modules: $MODULE_COUNT"
for d in "${MODULES[@]}"; do say "           $(modname "$d")"; done

# ---- 1. go vet ----
say ""
say "[1/5] go vet: looks for common coding mistakes (comes with Go)"
say "      Type:    static analysis (reads the code without running it)"
say "      Runs in: the root module only, like valkey-go's CI (dockertest.sh)"
START=$SECONDS
LOG="$OUT/go_vet.log"
out=$(cd "$REPO" && go vet ./... 2>&1)
code=$?
{ loghead "go vet ./...  (root module, as in the project's dockertest.sh)"; [ -n "$out" ] && echo "$out"; echo "exit code: $code"; } > "$LOG"
n=$(grep -cE '\.go:[0-9]+:[0-9]+: ' <<< "$out")
if [ "$code" -eq 0 ]; then VET_RES="no problems found"
elif [ "$n" -gt 0 ]; then VET_RES="$(count "$n" problem problems) found"
else VET_RES="error: go vet couldn't run (see the log)"; fi
row "$(modname .)" "$VET_RES"
say "      Log: $LOG   (took $((SECONDS - START)) s)"

# ---- 2. staticcheck ----
say ""
say "[2/5] staticcheck: looks for bugs and code-quality problems"
say "      Type:    static analysis (reads the code without running it)"
say "      Runs in: the root module only, with the same checks as valkey-go's CI"
if installed staticcheck; then
  START=$SECONDS
  LOG="$OUT/staticcheck.log"
  CHECKS="all,-ST1000,-ST1003,-ST1012,-ST1016,-ST1020,-ST1021,-U1000" # the checks used in dockertest.sh
  out=$(cd "$REPO" && staticcheck -checks "$CHECKS" ./... 2>&1)
  code=$?
  { loghead "staticcheck -checks \"$CHECKS\" ./...  ($(staticcheck -version))"; [ -n "$out" ] && echo "$out"; echo "exit code: $code"; } > "$LOG"
  n=$(grep -cE '\.go:[0-9]+:[0-9]+: ' <<< "$out")
  t=$(grep -cE '_test\.go:[0-9]+:[0-9]+: ' <<< "$out")
  if [ "$code" -eq 0 ]; then SC_RES="no findings"
  elif [ "$n" -gt 0 ] && [ "$n" -eq "$t" ]; then SC_RES="$(count "$n" finding findings), all in test files (valkey-go's CI ignores those)"
  elif [ "$n" -gt 0 ]; then SC_RES="$(count "$n" finding findings), $t of them in test files"
  else SC_RES="error: staticcheck couldn't run (see the log)"; fi
  row "$(modname .)" "$SC_RES"
  say "      Log: $LOG   (took $((SECONDS - START)) s)"
fi

# ---- 3. gosec ----
say ""
say "[3/5] gosec: looks for risky code patterns, such as weak crypto or unchecked errors"
say "      Type:    static security analysis, also called SAST (reads the code without running it)"
say "      Runs in: each module, on that module's own folders (test files are skipped)"
if installed gosec; then
  START=$SECONDS
  LOG="$OUT/gosec.log"
  JSON="$OUT/gosec_root.json"
  # gosec's progress messages, left out of the log; its warnings and errors are kept
  NOISE='Checking file|Checking package|Import directory|Including rules|Excluding rules|Including analyzers|Excluding analyzers|Searching directory|Excluding files'
  total=0 flagged=0 g_failed=0 g_partial=0
  loghead "gosec -fmt=text -color=false <the module's package folders>  (in each module; test files are skipped by default)" > "$LOG"
  for d in "${MODULES[@]}"; do
    # 'go list' gives the module's own package folders, so folders of other modules aren't counted twice
    mapfile -t dirs < <(cd "$REPO/$d" && go list -e -f '{{.Dir}}' ./... 2>"$TMP/err")
    if [ "${#dirs[@]}" -eq 0 ]; then
      row "$(modname "$d")" "error: go list found no packages (see the log)"
      { echo; echo "################ module: $d"; echo "go list found no packages:"; cat "$TMP/err"; } >> "$LOG"
      g_failed=$((g_failed + 1))
      continue
    fi
    out=$(cd "$REPO/$d" && gosec -fmt=text -color=false "${dirs[@]}" 2>"$TMP/err")
    code=$?
    { echo; echo "################ module: $d"; echo "$out"; grep -vE "$NOISE" "$TMP/err"; echo "exit code: $code"; } >> "$LOG"
    n=$(sed -n 's/^ *Issues : *\([0-9][0-9]*\).*/\1/p' <<< "$out" | tail -1)
    if [ -z "$n" ]; then row "$(modname "$d")" "error: gosec couldn't run (see the log)"; g_failed=$((g_failed + 1)); continue; fi
    res=$(count "$n" warning warnings)
    # "Golang errors" means gosec couldn't parse or type-check some files, so it may have missed warnings there
    if grep -q "^Golang errors in file" <<< "$out"; then
      res="$res; some files couldn't be analyzed (see the log)"
      g_partial=$((g_partial + 1))
    fi
    row "$(modname "$d")" "$res"
    total=$((total + n))
    [ "$n" -gt 0 ] && flagged=$((flagged + 1))
  done
  # The same results in one JSON file, for scripts. gosec run from the repo root also scans the folders
  # of the other modules, so this file covers all of them; its total is compared with the sum above.
  (cd "$REPO" && gosec -fmt=json -out "$JSON" ./... >/dev/null 2>&1)
  jtotal=$(grep -oE '"found": *[0-9]+' "$JSON" 2>/dev/null | grep -oE '[0-9]+$' | tail -1)
  GOSEC_RES="$(count "$total" warning warnings), in $flagged of $MODULE_COUNT modules"
  [ "$g_failed" -gt 0 ] && GOSEC_RES="$GOSEC_RES; $(count "$g_failed" module modules) couldn't be checked"
  [ "$g_partial" -gt 0 ] && GOSEC_RES="$GOSEC_RES; $(count "$g_partial" module modules) only partly checked"
  say "      Total: $GOSEC_RES"
  say "      Log:  $LOG   (took $((SECONDS - START)) s)"
  say "      JSON: $JSON   (all modules in one file, for scripts: ${jtotal:-?} warnings)"
  if [ -n "$jtotal" ] && [ "$jtotal" != "$total" ]; then
    say "      Note: the JSON file has $jtotal warnings, but the modules add up to $total"
  fi
fi

# ---- 4. govulncheck ----
say ""
say "[4/5] govulncheck: checks whether the code calls a function that has a published Go vulnerability"
say "      Type:    known-vulnerability check of the dependencies and the Go standard library"
say "      Runs in: each module (needs internet, for the Go vulnerability database)"
if installed govulncheck; then
  START=$SECONDS
  LOG="$OUT/govulncheck.log"
  called=0 failed=0 uncalled_ids=""
  loghead "govulncheck -show verbose ./...  (in each module; $(govulncheck -version 2>&1 | grep -m1 -o 'govulncheck@[^ ]*'))" > "$LOG"
  for d in "${MODULES[@]}"; do
    out=$(cd "$REPO/$d" && govulncheck -show verbose ./... 2>&1)
    code=$?
    { echo; echo "################ module: $d"; echo "$out"; echo "exit code: $code"; } >> "$LOG"
    ids=$(grep -oE 'Vulnerability #[0-9]+: GO-[0-9]+-[0-9]+' <<< "$out" | awk '{print $3}' | sort -u | paste -sd' ' -)
    case $code in
      0) # exit code 0: nothing in called code, but advisories for code that isn't called may be listed
        if [ -z "$ids" ]; then res="no known vulnerabilities"
        else res="none in called code; in code that isn't called: $ids"; uncalled_ids="$uncalled_ids $ids"; fi ;;
      3) # exit code 3: the code calls a vulnerable function
        res="VULNERABLE: the code calls a vulnerable function (see Symbol Results in the log): $ids"
        called=$((called + 1)) ;;
      *) # any other exit code: the check couldn't run
        failed=$((failed + 1))
        if grep -q "could not import C" <<< "$out"; then res="couldn't build it: install the RDMA headers (see docs/security-scanning.md)"
        elif no_internet "$out"; then res="couldn't download the vulnerability database (no internet?)"
        else res="error: govulncheck couldn't run (see the log)"; fi ;;
    esac
    row "$(modname "$d")" "$res"
  done
  uncalled_ids=$(tr ' ' '\n' <<< "$uncalled_ids" | grep . | sort -u | paste -sd' ' -)
  checked=$((MODULE_COUNT - failed))
  if [ "$called" -gt 0 ]; then VULN_RES="VULNERABLE: $(count "$called" "module calls" "modules call") a vulnerable function"
  elif [ "$checked" -eq 0 ]; then VULN_RES="no module could be checked (see the log)"
  else VULN_RES="nothing in called code"; fi
  [ -n "$uncalled_ids" ] && VULN_RES="$VULN_RES; in code that isn't called: $uncalled_ids"
  [ "$failed" -gt 0 ] && [ "$checked" -gt 0 ] && VULN_RES="$VULN_RES; only $checked of $MODULE_COUNT modules could be checked"
  say "      Log: $LOG   (took $((SECONDS - START)) s)"
fi

# ---- 5. OSV-Scanner ----
say ""
say "[5/5] OSV-Scanner: checks the dependency versions in each go.mod against the OSV.dev database"
say "      Type:    known-vulnerability check of the dependencies, also called SCA"
say "      Runs in: all go.mod files at once (needs internet)"
if installed osv-scanner; then
  START=$SECONDS
  LOG1="$OUT/osv-scanner.log"
  LOG2="$OUT/osv-scanner_all-vulns.log"
  JSON2="$OUT/osv-scanner_all-vulns.json"
  out1=$(cd "$REPO" && osv-scanner scan source -r . 2>&1)
  code1=$?
  { loghead "osv-scanner scan source -r .  ($(osv-scanner --version 2>&1 | head -1))"; echo "$out1"; echo "exit code: $code1"; } > "$LOG1"
  out2=$(cd "$REPO" && osv-scanner scan source -r --all-vulns . 2>&1)
  code2=$?
  { loghead "osv-scanner scan source -r --all-vulns .  (also lists advisories for code that isn't called)"; echo "$out2"; echo "exit code: $code2"; } > "$LOG2"
  # Exit codes: 0 = nothing found, 1-126 = vulnerabilities found, 127 = error, 128 = no packages found
  if [ "$code1" -eq 128 ]; then
    OSV_RES="no dependencies found"
    row "all go.mod files" "$OSV_RES"
  elif [ "$code1" -ge 127 ] || [ "$code2" -ge 127 ]; then
    if no_internet "$out1$out2"; then OSV_RES="couldn't reach OSV.dev (no internet?)"; else OSV_RES="error: OSV-Scanner couldn't run (see the logs)"; fi
    row "all go.mod files" "$OSV_RES"
  else
    # The advisories are read from OSV-Scanner's JSON output, whose format stays the same within a major
    # version, rather than from its table. One line per advisory: "module|advisory in package version (status)"
    have_jq=no found=""
    if command -v jq >/dev/null 2>&1; then
      LOG3="$OUT/osv-scanner_json.log" # the JSON scan's own messages
      (cd "$REPO" && osv-scanner scan source -r --all-vulns --format json . > "$JSON2" 2>"$LOG3")
      jcode=$?
      if [ "$jcode" -ge 127 ] || ! jq -e 'has("results")' "$JSON2" >/dev/null 2>&1; then
        say "      Note: OSV-Scanner's JSON output couldn't be read, so advisories aren't listed per module (see $LOG3)"
      else
        found=$(jq -r --arg a "$REPO/" --arg b "$REPO_REAL/" '
        .results[]? | (.source.path // "") as $path
        | ($path | ltrimstr($a) | ltrimstr($b) | ltrimstr("./") | rtrimstr("go.mod") | rtrimstr("/")) as $mod
        | .packages[]? | .package as $pkg | (.vulnerabilities // []) as $vulns
        | (if ((.groups // []) | length) > 0 then .groups else [{ids: [$vulns[]?.id]}] end)[]
        | . as $group | .ids[]? as $id
        | $group.experimental_analysis[$id].called as $called
        | ([$vulns[]? | select(.id == $id) | .affected[]? | select(.package.name == $pkg.name)
            | .ranges[]?.events[]? | .fixed // empty] | last) as $fixed
        | (if $mod == "" then "." else $mod end) + "|" + $id + " in " + ($pkg.name // "?") + " " + ($pkg.version // "?")
          + " (" + (if $called == true then "called" elif $called == false then "not called" else "called: unknown" end)
          + (if $fixed then "; fixed in " + $fixed else "" end) + ")"' "$JSON2" 2>"$TMP/err") && have_jq=yes
        [ "$have_jq" = no ] && say "      Note: couldn't read $JSON2: $(head -1 "$TMP/err")"
      fi
    fi
    for d in "${MODULES[@]}"; do
      m=${d#./}
      # OSV-Scanner may print go.mod paths in full, or relative to the folder it scanned
      if [ "$d" = . ]; then cands=("$REPO/go.mod" "$REPO_REAL/go.mod" "./go.mod" "go.mod")
      else cands=("$REPO/$m/go.mod" "$REPO_REAL/$m/go.mod" "./$m/go.mod" "$m/go.mod"); fi
      deps=""
      for c in "${cands[@]}"; do
        deps=$(grep -F "Scanned $c file and found" <<< "$out2" | sed -E 's/.*found ([0-9]+) package.*/\1/' | head -1)
        [ -n "$deps" ] && break
      done
      vulns=""
      [ "$have_jq" = yes ] && vulns=$(awk -F'|' -v m="$m" '$1 == m { printf "%s%s", (n++ ? "; " : ""), $2 }' <<< "$found")
      if [ -n "$vulns" ]; then res="${deps:-?} dependencies checked; $vulns"
      elif [ -z "$deps" ]; then res="not checked: OSV-Scanner didn't report scanning this go.mod (see $LOG2)"
      elif [ "$have_jq" = yes ]; then res="$deps dependencies checked; no known vulnerabilities"
      else res="$deps dependencies checked"; fi
      row "$(modname "$d")" "$res"
    done
    if [ "$have_jq" = yes ]; then # advisories for go.mod files that aren't one of the modules above
      while IFS='|' read -r m v; do
        [ -n "$m" ] && [ -z "${IS_MODULE[$m]:-}" ] && row "$m" "$v"
      done <<< "$found"
    fi
    # The default scan's total includes advisories whose call analysis couldn't run, not only those in called code.
    reported=$(sed -nE 's/^Total [0-9]+ packages? affected by ([0-9]+) known vulnerabilit.*/\1/p' <<< "$out1" | head -1)
    [ -z "$reported" ] && grep -q "No issues found" <<< "$out1" && reported=0
    if [ -n "$reported" ]; then
      OSV_RES="$(count "$reported" "known vulnerability" "known vulnerabilities") reported (in called code, or where call analysis didn't run)"
    else OSV_RES="couldn't read the number of reported vulnerabilities (see $LOG1)"; fi
    if [ "$have_jq" = yes ]; then
      not_called=$(grep "(not called" <<< "$found" | sed -E 's/^[^|]*\|([^ ]+) in .*/\1/' | sort | uniq -c |
        awk '{ printf "%s%s (%s)", (NR > 1 ? ", " : ""), $2, ($1 == 1 ? "1 go.mod file" : $1 " go.mod files") }')
      [ -n "$not_called" ] && OSV_RES="$OSV_RES; in code that isn't called: $not_called"
    elif ! command -v jq >/dev/null 2>&1; then
      say "      Note: install jq to see the advisories for each module; they are listed in $LOG2"
    fi
    say "      Total: $OSV_RES"
  fi
  say "      Log: $LOG1"
  say "      Log: $LOG2   (took $((SECONDS - START)) s)"
  [ -s "$JSON2" ] && say "      JSON: $JSON2"
fi

# ---- Summary: one line per scanner ----
say ""
say "Summary (all logs are in $OUT)"
line() { printf '  %-12s %-44s %s\n' "$1" "$2" "$3" | tee -a "$SUMMARY"; }
line "Scanner" "Log" "Result"
line "go vet" "go_vet.log" "$VET_RES"
line "staticcheck" "staticcheck.log" "$SC_RES"
line "gosec" "gosec.log, gosec_root.json" "$GOSEC_RES"
line "govulncheck" "govulncheck.log" "$VULN_RES"
line "OSV-Scanner" "osv-scanner.log, osv-scanner_all-vulns.log" "$OSV_RES"
say ""
say "This text is also saved as $SUMMARY"
