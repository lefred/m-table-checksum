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
# Test lab: source -> r1 -> r2 chain (row-based, GTID).
#
# Flavors: mysql (8.4), percona (Percona Server 8.4), mariadb (11.8),
#          mariadb-engine (13.0, binlog stored in InnoDB)
#
#   lab/lab.sh <flavor> up        start the 3 containers and replication
#   lab/lab.sh <flavor> seed      create test data on the source
#   lab/lab.sh <flavor> load      start background write load on the source
#   lab/lab.sh <flavor> stop_load stop all load sessions
#   lab/lab.sh <flavor> ooo       MariaDB, STRICT=0: out-of-order GTIDs in domain 1 (other server_id)
#   lab/lab.sh <flavor> holes     MariaDB, STRICT=0 + GAPS=1 load: same-server out-of-order GTIDs in domain 2
#   lab/lab.sh <flavor> drift     silently corrupt r1 and r2 (sql_log_bin=0)
#   lab/lab.sh <flavor> bigdrift  corrupt hundreds of rows, every column type (for --fix-dir)
#   lab/lab.sh <flavor> apply DIR apply the --fix-dir files of DIR on r1 and r2
#   lab/lab.sh <flavor> run [..]  run m-table-checksum against the chain
#   lab/lab.sh <flavor> down      remove everything
#
# Environment:
#   RT=docker        container runtime (default: podman, else docker)
#   IMAGE=...        override the image
#   STRICT=0         MariaDB: gtid_strict_mode=OFF (default ON)
#   DOMAINS="0 1 2"  MariaDB: one writer per GTID domain (default "0")
#   GAPS=1           MariaDB: the domain 2 writer jumps gtid_seq_no forward
#   THROTTLE=0.001   sleep (seconds) per load iteration, so replicas keep up
#   DATADIR=/path    keep the servers' datadirs there (e.g. a bigger disk)
set -euo pipefail

FLAVOR=${1:?mysql|percona|mariadb|mariadb-engine}; CMD=${2:?up|seed|load|ooo|holes|drift|bigdrift|apply|run|stop_load|down}; shift 2
RT=${RT:-$(command -v podman || command -v docker)}
HERE=$(cd "$(dirname "$0")" && pwd)
NET=mtc-$FLAVOR
PW=root

# host ports stay below the ephemeral range (32768+ on Linux): a client
# connection's local port, even in TIME_WAIT, could block them
case $FLAVOR in
  mysql)   IMAGE=${IMAGE:-docker.io/library/mysql:8.4};   BASE=13306; CLI=mysql ;;
  percona) IMAGE=${IMAGE:-docker.io/percona/percona-server:8.4}; BASE=16306; CLI=mysql ;;
  mariadb) IMAGE=${IMAGE:-docker.io/library/mariadb:11.8}; BASE=23306; CLI=mariadb ;;
  mariadb-engine) IMAGE=${IMAGE:-docker.io/library/mariadb:13.0}; BASE=26306; CLI=mariadb ;;
  *) echo "flavor must be mysql, percona, mariadb or mariadb-engine" >&2; exit 2 ;;
esac
STRICT=${STRICT:-1}
is_maria() { [[ $FLAVOR == mariadb* ]]; }
is_mysql() { ! is_maria; }   # MySQL or Percona Server
strict_opt() { [[ $STRICT == 1 ]] && echo --gtid-strict-mode=ON || echo --gtid-strict-mode=OFF; }
NODES=(src r1 r2)
cname() { echo "mtc-$FLAVOR-$1"; }
port()  { echo $((BASE + $1)); }
sqlc()  { local n=$1; shift; "$RT" exec -i "$(cname "$n")" $CLI -uroot -p$PW -N "$@"; }

# TLS: a lab CA, one certificate per server (127.0.0.1, localhost and the
# container name), and an unrelated CA for negative tests.
CERTS="${DATADIR:-$HERE/.state}/certs-$FLAVOR"
certs() {
  [[ -f $CERTS/ca.pem ]] && return
  mkdir -p "$CERTS"; chmod 755 "$CERTS"
  local q=(-loglevel error)
  openssl req -x509 -newkey rsa:2048 -nodes -keyout "$CERTS/ca-key.pem" -out "$CERTS/ca.pem" -days 30 -subj "/CN=mtc lab CA" 2>/dev/null
  openssl req -x509 -newkey rsa:2048 -nodes -keyout "$CERTS/other-ca-key.pem" -out "$CERTS/other-ca.pem" -days 30 -subj "/CN=unrelated CA" 2>/dev/null
  local n
  for n in "${NODES[@]}"; do
    openssl req -newkey rsa:2048 -nodes -keyout "$CERTS/$n-key.pem" -out "$CERTS/$n.csr" -subj "/CN=$(cname "$n")" 2>/dev/null
    openssl x509 -req -in "$CERTS/$n.csr" -CA "$CERTS/ca.pem" -CAkey "$CERTS/ca-key.pem" -CAcreateserial \
      -out "$CERTS/$n.pem" -days 30 -extfile <(printf 'subjectAltName=DNS:%s,DNS:localhost,IP:127.0.0.1' "$(cname "$n")") 2>/dev/null
  done
  chmod 644 "$CERTS"/*.pem   # read by the servers' own user (lab only)
}

wait_user() { until [[ $(sqlc "$1" -e "SELECT COUNT(*) FROM mysql.user WHERE user='repl'" 2>/dev/null) == 1 ]]; do sleep 1; done; }

up() {
  certs
  "$RT" network exists "$NET" 2>/dev/null || "$RT" network create "$NET" >/dev/null 2>&1 || true
  for i in 0 1 2; do
    local n=${NODES[$i]} p; p=$(port $i)
    if is_mysql; then
      opts=(--server-id=$((i+1)) --gtid-mode=ON --enforce-gtid-consistency=ON --log-bin=binlog
            --binlog-format=ROW --report-host=127.0.0.1 --report-port="$p" --replica-parallel-workers=4)
      env=(-e MYSQL_ROOT_PASSWORD=$PW)
    else
      opts=(--server-id=$((i+1)) --log-slave-updates --binlog-format=ROW "$(strict_opt)"
            --report-host=127.0.0.1 --report-port="$p"
            --slave-parallel-threads=4 --slave-parallel-mode=optimistic)
      if [[ $FLAVOR == mariadb-engine ]]; then
        opts+=(--log-bin --binlog-storage-engine=innodb)   # no file name allowed here
      else
        opts+=(--log-bin=binlog)
      fi
      env=(-e MARIADB_ROOT_PASSWORD=$PW)
    fi
    opts+=(--ssl-ca=/etc/mtc-certs/ca.pem --ssl-cert=/etc/mtc-certs/$n.pem --ssl-key=/etc/mtc-certs/$n-key.pem)
    local vol=(-v "$CERTS:/etc/mtc-certs:z,ro")
    if [[ -n ${DATADIR:-} ]]; then
      mkdir -p "$DATADIR/$FLAVOR/$n"
      vol+=(-v "$DATADIR/$FLAVOR/$n:/var/lib/mysql:Z,U")
    fi
    "$RT" run -d --name "$(cname "$n")" --network "$NET" -p "$p:3306" "${env[@]}" "${vol[@]}" "$IMAGE" "${opts[@]}" >/dev/null
  done
  for n in "${NODES[@]}"; do
    printf 'waiting for %s' "$(cname "$n")"
    until sqlc "$n" -e "SELECT 1" >/dev/null 2>&1; do printf .; sleep 2; done; echo
  done
  # the image entrypoints leave local GTIDs behind: start from a clean history
  for n in "${NODES[@]}"; do
    if is_mysql; then sqlc "$n" -e "RESET BINARY LOGS AND GTIDS"
    else sqlc "$n" -e "RESET MASTER; SET GLOBAL gtid_slave_pos=''"; fi
  done
  sqlc src -e "CREATE USER 'repl'@'%' IDENTIFIED BY 'repl'; GRANT REPLICATION SLAVE ON *.* TO 'repl'@'%';"
  if is_mysql; then
    for pair in "r1 src" "r2 r1"; do set -- $pair
      wait_user "$2"
      sqlc "$1" -e "CHANGE REPLICATION SOURCE TO SOURCE_HOST='$(cname "$2")', SOURCE_USER='repl',
        SOURCE_PASSWORD='repl', SOURCE_AUTO_POSITION=1, GET_SOURCE_PUBLIC_KEY=1; START REPLICA;"
    done
  else
    for pair in "r1 src" "r2 r1"; do set -- $pair
      wait_user "$2"
      sqlc "$1" -e "CHANGE MASTER TO MASTER_HOST='$(cname "$2")', MASTER_USER='repl',
        MASTER_PASSWORD='repl', MASTER_USE_GTID=slave_pos; START SLAVE;"
    done
  fi
  echo "chain up: src:$(port 0) -> r1:$(port 1) -> r2:$(port 2)"
}

seed() {
  sqlc src < "$HERE/seed.sql"
  is_maria && sqlc src < "$HERE/seed-domains.sql"
  sleep 3
  for n in "${NODES[@]}"; do
    printf '%-4s t1=%s gtid=%s\n' "$n" "$(sqlc "$n" -e 'SELECT COUNT(*) FROM test.t1')" \
      "$(sqlc "$n" -e "SELECT $(is_maria && echo @@gtid_current_pos || echo @@gtid_executed)")"
  done
}

load() {
  # long sessions doing random writes, away from the rows `drift` touches
  local d
  for d in ${DOMAINS:-0}; do
    if [[ $d == 0 ]]; then
      "$RT" exec -d "$(cname src)" $CLI -uroot -p$PW -e "SET @throttle=${THROTTLE:-0}; CALL test.gen_load(10000000)"
    else
      is_maria || { echo "GTID domains are MariaDB only" >&2; exit 2; }
      local gaps=0; [[ $d == 2 && ${GAPS:-0} == 1 ]] && gaps=50
      "$RT" exec -d "$(cname src)" $CLI -uroot -p$PW \
        -e "SET @throttle=${THROTTLE:-0}; SET SESSION gtid_domain_id=$d; CALL test.dom_load(10000000, $gaps)"
    fi
  done
  echo "load running on $(cname src), domains: ${DOMAINS:-0}$([[ ${GAPS:-0} == 1 ]] && echo ", gaps in domain 2")"
}

ooo() {
  [[ $STRICT == 0 ]] || { echo "ooo needs STRICT=0 (out-of-order GTIDs are refused in strict mode)" >&2; exit 2; }
  "$RT" exec -d "$(cname src)" $CLI -uroot -p$PW -e "SET @throttle=${THROTTLE:-0}; SET SESSION gtid_domain_id=1; CALL test.ooo_load(10000000)"
  echo "out-of-order GTID injection running in domain 1"
}

drift() {
  sqlc r2 -e "SET SESSION sql_log_bin=0;
    UPDATE test.t1 SET c='drifted!' WHERE id=4242;
    UPDATE test.t1 SET n=NULL WHERE id=999;
    DELETE FROM test.t2 WHERE a=7 AND b='b-3';"
  sqlc r1 -e "SET SESSION sql_log_bin=0;
    UPDATE test.t1 SET b='' WHERE id=1234;
    INSERT INTO test.t3 VALUES (424242, 'extra');
    INSERT INTO test.t2 VALUES (8, 'zz-extra', 'only on r1');"
  echo "drift injected: r2 t1(4242 different, 999 different) t2(7,b-3 missing); r1 t1(1234 ''≠NULL) t2(8,zz-extra extra) t3(extra row)"
  if is_maria; then
    sqlc r2 -e "SET SESSION sql_log_bin=0; UPDATE test.dom1 SET v='drifted!' WHERE id=77;"
    sqlc r1 -e "SET SESSION sql_log_bin=0; DELETE FROM test.dom2 WHERE id=88;"
    echo "               r2 dom1(77 different); r1 dom2(88 missing)"
  fi
}

# Rows the load never touches: t1 ids < 50000, t2 a < 100.
bigdrift() {
  sqlc r2 -e "SET SESSION sql_log_bin=0;
    UPDATE test.t1 SET c=CONCAT(c,' ✗'), pad='zz', ts='2001-02-03 04:05:06.123456', d=-d,
                       f=f*3.000001, j=IF(id%2=0, NULL, JSON_ARRAY(id, 'x')),
                       b=IF(b IS NULL, X'00FF27', NULL), n=IF(n IS NULL, 0, NULL)
      WHERE id BETWEEN 2000 AND 2199;
    DELETE FROM test.t1 WHERE id BETWEEN 3000 AND 3299;
    DELETE FROM test.t2 WHERE a BETWEEN 10 AND 19;"
  sqlc r1 -e "SET SESSION sql_log_bin=0;
    UPDATE test.t2 SET v=CONCAT('it''s ', CHAR(92), ' \"different\" ', a) WHERE a BETWEEN 20 AND 29;
    INSERT INTO test.t2 SELECT x.i + 10*y.i, CONCAT('extra-', x.i), NULL FROM test.digits x, test.digits y WHERE y.i < 5;"
  echo "big drift: r2 t1 200 different + 300 missing, t2 100 missing; r1 t2 100 different + 50 extra"
}

apply() {
  local dir=${1:?fix directory}
  for i in 1 2; do
    local f="$dir/127.0.0.1_$(port $i).sql"
    local out; out=$(sqlc "${NODES[$i]}" -vvv < "$f" 2>&1 | grep -v Warning)
    local total fixed; total=$(grep -cE '^(INSERT|UPDATE|DELETE) ' "$f" || true); fixed=$(grep -c 'Query OK, 1 row affected' <<<"$out" || true)
    echo "applied $f on ${NODES[$i]}: $total statement(s), $fixed row(s) fixed, $((total - fixed)) changed nothing (row changed since the check)"
    grep -i error <<<"$out" || true
  done
}

run() {
  go build -o "$HERE/../bin/m-table-checksum" "$HERE/../cmd/m-table-checksum"
  MYSQL_PWD=$PW "$HERE/../bin/m-table-checksum" --source 127.0.0.1:"$(port 0)" --discover --databases test "$@"
}

stop_load() {
  # procedure sessions show their current inner statement in the processlist,
  # not "CALL ...": kill every other root session that is running a query
  sqlc src -e "SELECT CONCAT('KILL ', id, ';') FROM information_schema.PROCESSLIST
               WHERE user='root' AND command='Query' AND id <> CONNECTION_ID()" | sqlc src >/dev/null 2>&1 || true
  echo "load stopped"
}

holes() {
  [[ $STRICT == 0 ]] || { echo "holes needs STRICT=0" >&2; exit 2; }
  "$RT" exec -d "$(cname src)" $CLI -uroot -p$PW -e "SET SESSION gtid_domain_id=2; CALL test.hole_load(10000000)"
  echo "same-server out-of-order GTID injection running in domain 2 (needs the GAPS=1 domain 2 load)"
}

down() {
  # -v: also the anonymous volume the images declare for /var/lib/mysql
  for n in "${NODES[@]}"; do "$RT" rm -f -v "$(cname "$n")" >/dev/null 2>&1 || true; done
  "$RT" network rm "$NET" >/dev/null 2>&1 || true
  # the port forwarder can outlive the container for a moment
  local i
  for i in $(seq 1 30); do
    ss -ltn 2>/dev/null | grep -qE ":($(port 0)|$(port 1)|$(port 2))\b" || break
    sleep 0.5
  done
  rm -rf "$CERTS"
  if [[ -n ${DATADIR:-} && -d $DATADIR/$FLAVOR ]]; then
    # owned by the container's user: rootless podman maps it to a sub-UID
    if [[ $RT == *podman ]]; then "$RT" unshare rm -rf "$DATADIR/$FLAVOR"; else rm -rf "$DATADIR/$FLAVOR"; fi
  fi
}

"$CMD" "$@"
