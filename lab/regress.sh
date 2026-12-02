#!/usr/bin/env bash
# m-table-checksum
# Copyright (C) 2026 Frédéric Descamps - lefred
#
# This program is free software; you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation; version 2 of the License.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program; if not, write to the Free Software
# Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston, MA 02110-1301 USA.
#
# End-to-end regression suite: builds each flavor's lab chain, injects known
# drift under write load, runs every scenario and checks the results.
#
#   lab/regress.sh                     all flavors
#   lab/regress.sh mysql mariadb       some of them
#
# Environment: RT, DATADIR (see lab.sh), RACE=1 (race-detector build),
# KEEP=1 (leave the last chain running), OUT=dir (logs, default: a temp dir).
#
# Every check compares "table replica kind count" lines (rows reported as
# missing / extra / different, "chunk" for a keyless table) with the drift
# injected below. Exit code: 0 all passed, 1 a check failed.
set -uo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/.." && pwd)
LAB="$HERE/lab.sh"
RT=${RT:-$(command -v podman || command -v docker)}
OUT=${OUT:-$(mktemp -d -t mtc-regress.XXXXXX)}
BIN="$ROOT/bin/m-table-checksum-regress"
FLAVORS=("$@"); [[ ${#FLAVORS[@]} -gt 0 ]] || FLAVORS=(mysql percona mariadb mariadb-engine)
mkdir -p "$OUT"

if [[ ${RACE:-0} == 1 ]]; then go build -race -o "$BIN" "$ROOT/cmd/m-table-checksum"
else go build -o "$BIN" "$ROOT/cmd/m-table-checksum"; fi || exit 1

PASS=0; FAIL=0; FAILED=()
ok()   { PASS=$((PASS+1)); printf '  PASS %s\n' "$1"; }
fail() { FAIL=$((FAIL+1)); FAILED+=("$FL: $1"); printf '  FAIL %s%s\n' "$1" "${2:+ ($2)}"; }

base_port() { case $1 in mysql) echo 13306;; percona) echo 16306;; mariadb) echo 23306;; mariadb-engine) echo 26306;; esac; }
is_maria()  { [[ $1 == mariadb* ]]; }

# "table replica kind count" from a JSON output
summarize() {
  jq -r --arg r1 ":$((BASE+1))" --arg r2 ":$((BASE+2))" '
    select(.type=="table") | .table as $t | .diffs[]? |
    (if (.replica|endswith($r1)) then "r1" elif (.replica|endswith($r2)) then "r2" else .replica end) as $rep |
    if .drilldown then (.rows[]? | "\($t) \($rep) \(.kind)") else "\($t) \($rep) chunk" end' "$1" |
    sort | uniq -c | awk '{print $2, $3, $4, $1}'
}
jsum() { jq -r "select(.type==\"summary\") | .$2" "$1"; }

expected() {
  cat <<'EOF'
many.s30 r2 missing 1
many.s40 r1 extra 1
many.s7 r2 different 1
test.t1 r1 different 1
test.t1 r2 different 202
test.t1 r2 missing 300
test.t2 r1 different 100
test.t2 r1 extra 51
test.t2 r2 missing 101
test.t3 r1 chunk 1
test.zbig r1 different 1
test.zbig r2 different 2
EOF
  if is_maria "$FL"; then printf 'test.dom1 r2 different 1\ntest.dom2 r1 missing 1\n'; fi
}

# same_as NAME OUTPUT: the run's differences are exactly the expected ones
same_as() {
  local name=$1 out=$2
  if diff <(expected | sort) <(summarize "$out") > "$out.diff"; then ok "$name"
  else fail "$name" "see $out.diff"; fi
}

setup() {
  local cli=mysql; is_maria "$FL" && cli=mariadb
  sql() { "$RT" exec -i "mtc-$FL-$1" $cli -uroot -proot "${@:2}" 2>/dev/null; }
  "$LAB" "$FL" down >/dev/null 2>&1
  "$LAB" "$FL" up > "$OUT/$FL.up.log" 2>&1 || { fail "lab up" "$OUT/$FL.up.log"; return 1; }
  "$LAB" "$FL" seed >> "$OUT/$FL.up.log" 2>&1
  {
    echo "CREATE DATABASE many;"
    for i in $(seq 1 50); do
      echo "CREATE TABLE many.s$i (id INT PRIMARY KEY, v VARCHAR(40));"
      echo "INSERT INTO many.s$i SELECT a.i+10*b.i, CONCAT('v', a.i) FROM test.digits a, test.digits b;"
    done
    echo "CREATE TABLE test.zbig (id INT PRIMARY KEY AUTO_INCREMENT, a INT, b VARCHAR(100), c DATETIME, d DECIMAL(12,2));"
    echo "INSERT INTO test.zbig (a,b,c,d) SELECT x.i*1000+y.i*100+z.i*10+w.i, REPEAT(CHAR(65+w.i),60), NOW(), x.i*1.5 FROM test.digits x, test.digits y, test.digits z, test.digits w;"
    for _ in 1 2 3 4; do echo "INSERT INTO test.zbig (a,b,c,d) SELECT a,b,c,d FROM test.zbig;"; done
  } | sql src
  until [[ $(sql r2 -N -e "SELECT COUNT(*) FROM test.zbig") == 160000 ]]; do sleep 1; done
  sql r2 -e "SET SESSION sql_log_bin=0; UPDATE many.s7 SET v='drift' WHERE id=5; DELETE FROM many.s30 WHERE id=99;
             UPDATE test.zbig SET b='drift' WHERE id IN (17, 150000);"
  sql r1 -e "SET SESSION sql_log_bin=0; INSERT INTO many.s40 VALUES (1000, 'extra'); UPDATE test.zbig SET d=0 WHERE id=42;"
  # MariaDB replicas on this lab fall behind 3 writers at the MySQL rate
  # (and --max-lag then rightly holds the run)
  local thr=0.0005; is_maria "$FL" && thr=0.002
  if is_maria "$FL"; then THROTTLE=$thr DOMAINS="0 1 2" GAPS=1 "$LAB" "$FL" load >/dev/null 2>&1
  else THROTTLE=0.0005 "$LAB" "$FL" load >/dev/null 2>&1; fi
  sleep 5
  "$LAB" "$FL" drift >/dev/null 2>&1
  "$LAB" "$FL" bigdrift >/dev/null 2>&1
  sleep 3
}

run_flavor() {
  FL=$1; BASE=$(base_port "$FL"); local o="$OUT/$FL"
  echo "== $FL (logs in $o.*)"
  setup || return
  # --max-lag 30s: the lab's MariaDB replicas hover a few seconds behind
  # their write load; --max-lag itself is checked below
  local tool=(timeout 300 env MYSQL_PWD=root "$BIN" --source "127.0.0.1:$BASE" --discover --databases many,test
              --max-diff-rows 100000 --output json --verbose --max-lag 30s)

  "${tool[@]}" > "$o.base.json" 2> "$o.base.err"; local e=$?
  [[ $e == 1 && $(jsum "$o.base.json" errors) == 0 ]] && ok "default run: exit 1, no error" || fail "default run: exit $e" "$o.base.err"
  same_as "default run: expected differences" "$o.base.json"
  case $FL in
    mysql) grep -q 'exact=false' "$o.base.err" && ok "MySQL sync points are not exact (confirmed instead)" || fail "MySQL exactness" ;;
    percona|mariadb) if grep 'sync point at GTID' "$o.base.err" | grep -q 'exact=false'; then fail "$FL: every sync point exact" "$o.base.err"
                     else ok "every sync point exact (lock-free)"; fi ;;
    mariadb-engine) grep -q 'exact=true' "$o.base.err" && ok "exact sync points (binlog in InnoDB)" || fail "engine exactness" "$o.base.err" ;;
  esac

  "${tool[@]}" --parallel 4 > "$o.par.json" 2> "$o.par.err"
  same_as "--parallel 4" "$o.par.json"
  # one sync point per table: only the tables with drift (each MariaDB sync
  # point reconnects the replicas, which then fall behind the write load)
  local drifted=many.s7,many.s30,many.s40,test.digits,test.t1,test.t2,test.t3,test.zbig
  is_maria "$FL" && drifted+=,test.dom1,test.dom2
  "${tool[@]}" --reuse-sync-points=false --tables "$drifted" > "$o.noreuse.json" 2> "$o.noreuse.err"
  same_as "--reuse-sync-points=false" "$o.noreuse.json"
  [[ $(jsum "$o.noreuse.json" sync_points) -gt $(jsum "$o.base.json" sync_points) ]] \
    && ok "reuse saves sync points ($(jsum "$o.base.json" sync_points) for all tables vs $(jsum "$o.noreuse.json" sync_points) for the drifted ones)" || fail "sync point reuse"
  if ! is_maria "$FL"; then
    "${tool[@]}" --source-lock > "$o.lock.json" 2> "$o.lock.err"
    same_as "--source-lock" "$o.lock.json"
  fi

  # load protection: a pause file for 3s
  rm -f "$o.pause"
  "${tool[@]}" --pause-file "$o.pause" > "$o.pause.json" 2> "$o.pause.err" & local p=$!
  until grep -q 'many.s20' "$o.pause.err" 2>/dev/null || ! kill -0 $p 2>/dev/null; do sleep 0.05; done
  touch "$o.pause"; sleep 3; rm -f "$o.pause"; wait $p
  [[ $(jsum "$o.pause.json" paused_ms) -ge 2500 ]] && ok "pause file paused the run ($(jsum "$o.pause.json" paused_ms) ms)" || fail "pause file" "$o.pause.err"
  same_as "results after a pause" "$o.pause.json"

  # --max-lag: a replica whose applier stops for 5s
  # (held by a pause file until the applier is stopped: past the preflight
  # checks, which require replication to run)
  touch "$o.lagpause"
  "${tool[@]}" --max-lag 1s --max-load '' --pause-file "$o.lagpause" --tables many.s1,many.s2,test.t2 \
    > "$o.lag.json" 2> "$o.lag.err" & p=$!
  until grep -q 'paused: pause file' "$o.lag.err" 2>/dev/null || ! kill -0 $p 2>/dev/null; do sleep 0.05; done
  local cli=mysql; is_maria "$FL" && cli=mariadb
  "$RT" exec "mtc-$FL-r2" $cli -uroot -proot -e "STOP $(is_maria "$FL" && echo SLAVE || echo REPLICA) SQL_THREAD" 2>/dev/null
  rm -f "$o.lagpause"
  sleep 5
  "$RT" exec "mtc-$FL-r2" $cli -uroot -proot -e "START $(is_maria "$FL" && echo SLAVE || echo REPLICA) SQL_THREAD" 2>/dev/null
  wait $p; e=$?
  if [[ $e == 1 ]] && grep -q 'replication not running on' "$o.lag.err" && diff <(expected | grep '^test.t2 ') <(summarize "$o.lag.json") >/dev/null; then
    ok "--max-lag: paused while a replica did not replicate ($(jsum "$o.lag.json" paused_ms) ms)"
  else fail "--max-lag: exit $e" "$o.lag.err"; fi

  # resume: SIGKILL in the middle of test.zbig, then the same command
  rm -f "$o.state"
  # small fixed chunks and batches: many checkpoints before the kill
  local small=(--chunk-time 0 --chunk-size 1000 --batch 2)
  "${tool[@]}" "${small[@]}" --resume "$o.state" > "$o.kill.json" 2> "$o.kill.err" & p=$!
  until [[ $(jq -r '(.partial["test.zbig"].chunks // 0)' "$o.state" 2>/dev/null) -ge 2 ]] || ! kill -0 $p 2>/dev/null; do sleep 0.05; done
  # $p is timeout(1): kill the tool itself, its child
  local tp; tp=$(pgrep -P $p)
  if [[ -n $tp ]] && kill -KILL $tp 2>/dev/null; then
    wait $p 2>/dev/null
    "${tool[@]}" "${small[@]}" --resume "$o.state" > "$o.resume.json" 2> "$o.resume.err"
    grep -q '"type":"resume"' "$o.resume.json" && ok "resumed after SIGKILL ($(jq -c 'select(.type=="resume") | .partial' "$o.resume.json" | head -c 80))" || fail "resume record" "$o.resume.json"
    same_as "results after SIGKILL + resume" "$o.resume.json"
    [[ $(jq -r .finished "$o.state") == true ]] && ok "state finished" || fail "state finished"
  else
    wait $p; fail "resume" "the run ended before it could be killed"
  fi

  # DDL: rebuild test.t2 on the source while it is checked on a reused sync point
  "${tool[@]}" --tables many.s1,many.s2,test.t2 > "$o.ddl.json" 2> "$o.ddl.err" & p=$!
  until grep -q 'test.t2: reusing' "$o.ddl.err" 2>/dev/null || ! kill -0 $p 2>/dev/null; do sleep 0.02; done
  local cli=mysql; is_maria "$FL" && cli=mariadb
  "$RT" exec "mtc-$FL-src" $cli -uroot -proot -e "ALTER TABLE test.t2 FORCE" 2>/dev/null
  wait $p; e=$?
  if [[ $e == 1 ]] && diff <(expected | grep '^test.t2 ') <(summarize "$o.ddl.json") >/dev/null; then
    ok "table rebuilt during its check: no hang, same differences$(grep -q 'checking it again' "$o.ddl.err" && echo ', retried')"
  else fail "DDL during the check: exit $e" "$o.ddl.err"; fi

  # connections: TLS modes, option files
  local cnf="$o.cnf"
  "${tool[@]}" --ssl-mode REQUIRED > "$o.tls.json" 2> "$o.tls.err"
  same_as "--ssl-mode REQUIRED" "$o.tls.json"
  local certs="${DATADIR:-$HERE/.state}/certs-$FL"
  "${tool[@]}" --ssl-ca "$certs/ca.pem" > "$o.tlsca.json" 2> "$o.tlsca.err"
  same_as "--ssl-ca (VERIFY_CA)" "$o.tlsca.json"
  "${tool[@]}" --ssl-ca "$certs/ca.pem" --ssl-mode VERIFY_IDENTITY > "$o.tlsid.json" 2> "$o.tlsid.err"
  same_as "--ssl-mode VERIFY_IDENTITY" "$o.tlsid.json"
  "${tool[@]}" --ssl-ca "$certs/other-ca.pem" > "$o.tlsbad.json" 2> "$o.tlsbad.err"; e=$?
  [[ $e == 2 ]] && grep -q 'certificate' "$o.tlsbad.err" && ok "VERIFY_CA refuses servers signed by another CA" \
    || fail "VERIFY_CA with the wrong CA: exit $e" "$o.tlsbad.err"
  printf '[client]\nuser = root\npassword = root\n' > "$cnf"
  timeout 300 env -u MYSQL_PWD "$BIN" --defaults-file "$cnf" --source "127.0.0.1:$BASE" --discover --databases many,test \
    --max-diff-rows 100000 --output json > "$o.cnf.json" 2> "$o.cnf.err"
  same_as "credentials from --defaults-file" "$o.cnf.json"
  printf '[client]\nuser = root\npassword = wrong\n' > "$cnf"
  timeout 300 env -u MYSQL_PWD "$BIN" --defaults-file "$cnf" --password root --source "127.0.0.1:$BASE" --discover \
    --databases many,test --max-diff-rows 100000 --output json > "$o.cnf2.json" 2> "$o.cnf2.err"
  same_as "--password overrides the option file" "$o.cnf2.json"

  # one run per topology, recovery after a run died in a sync point
  local sd="$o.statedir"; rm -rf "$sd"
  "${tool[@]}" --state-dir "$sd" --pause-file "$o.hold" > /dev/null 2>&1 & p=$!
  touch "$o.hold"; sleep 3
  "${tool[@]}" --state-dir "$sd" > "$o.second.json" 2> "$o.second.err"; e=$?
  rm -f "$o.hold"; kill $p 2>/dev/null; wait $p 2>/dev/null
  [[ $e == 2 ]] && grep -q 'another m-table-checksum run' "$o.second.err" && ok "a second run on the same source is refused" \
    || fail "concurrent runs: exit $e" "$o.second.err"
  local mark; mark=$(ls "$sd"/*.lock | sed 's/\.lock$/.sync/')
  printf '{"pid":999999,"since":"2026-01-01T00:00:00Z","source":"127.0.0.1:%s","replicas":["127.0.0.1:%s"]}' "$BASE" "$((BASE+1))" > "$mark"
  "$RT" exec "mtc-$FL-r1" $cli -uroot -proot -e "STOP $(is_maria "$FL" && echo SLAVE || echo REPLICA)" 2>/dev/null
  "${tool[@]}" --state-dir "$sd" > "$o.recover.json" 2> "$o.recover.err"
  if grep -q 'restarted replication, left stopped by an interrupted run' "$o.recover.json" && [[ ! -e $mark ]]; then
    ok "replica left stopped by a dead run: restarted"
  else fail "recovery" "$o.recover.json"; fi
  same_as "results after recovery" "$o.recover.json"

  # fix SQL: generate, apply on the replicas, check again
  rm -rf "$o.fix"
  "${tool[@]}" --fix-dir "$o.fix" > "$o.fix.json" 2> "$o.fix.err"
  "$LAB" "$FL" apply "$o.fix" > "$o.apply.log" 2>&1
  "${tool[@]}" > "$o.after.json" 2> "$o.after.err"
  if diff <(echo "test.t3 r1 chunk 1") <(summarize "$o.after.json") > "$o.after.diff"; then
    ok "fix SQL applied: only the keyless table differs"
  else fail "fix SQL" "$o.after.diff"; fi

  # replication must still be running everywhere
  local broken=0 n
  for n in r1 r2; do
    "$RT" exec "mtc-$FL-$n" $cli -uroot -proot -e "SHOW $(is_maria "$FL" && echo SLAVE || echo REPLICA) STATUS\G" 2>/dev/null |
      grep -qE '(Slave|Replica)_SQL_Running: Yes' || broken=1
  done
  [[ $broken == 0 ]] && ok "replication still running" || fail "replication stopped"

  "$LAB" "$FL" stop_load >/dev/null 2>&1
  [[ ${KEEP:-0} == 1 && $FL == "${FLAVORS[-1]}" ]] || "$LAB" "$FL" down >/dev/null 2>&1
}

for f in "${FLAVORS[@]}"; do run_flavor "$f"; done
echo
echo "$PASS passed, $FAIL failed (logs: $OUT)"
for f in "${FAILED[@]}"; do echo "  FAILED: $f"; done
[[ $FAIL == 0 ]]
