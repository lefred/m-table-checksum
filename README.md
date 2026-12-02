# m-table-checksum

Checks that MySQL / MariaDB replicas hold the same data as their source when
replication is **row-based**. It replaces pt-table-checksum, which needs
statement-based replication.

## Why pt-table-checksum's approach stops working

pt-table-checksum runs `REPLACE INTO checksums SELECT … CRC32 …` with
`binlog_format=STATEMENT`, and every replica re-executes it against its own
data. With RBR the replica only applies the source's result rows, so it never
computes anything itself. Chained replicas with `log_replica_updates` re-log
the result as row events, `binlog_format` is deprecated, and managed services
don't let you switch it per session.

## How it works

The tool computes checksums **on every node itself**, inside InnoDB
consistent-snapshot transactions that are all positioned at the **same GTID
set G**. Each server reads the table "at the same logical time" while
replication keeps running. The source receives no writes, the replicas need no
checksum table, and `super_read_only` everywhere is fine.

### Sync protocol (shared by the tables, re-run every `--max-snapshot-age`)

```
0 replicas  wait, replication running, until they have the source's current
            position (WAIT_FOR_EXECUTED_GTID_SET / MASTER_GTID_WAIT)
1 replicas  STOP REPLICA SQL_THREAD                 (MariaDB: STOP SLAVE)
2 source    open snapshot, read G  (see the table below)
3 replicas  START REPLICA SQL_THREAD UNTIL SQL_AFTER_GTIDS = G
            (MariaDB: START SLAVE UNTIL master_gtid_pos = G)
            wait until stopped, verify G is applied,
            START TRANSACTION WITH CONSISTENT SNAPSHOT, START REPLICA
```

```mermaid
sequenceDiagram
    autonumber
    participant T as m-table-checksum
    participant S as source
    participant R1 as replica r1
    participant R2 as replica r2 (reads r1)
    T->>R1: WAIT_FOR_EXECUTED_GTID_SET / MASTER_GTID_WAIT (still running)
    T->>R2: same
    T->>R1: STOP REPLICA SQL_THREAD
    T->>R2: STOP REPLICA SQL_THREAD
    Note over R1,R2: applier stopped (50–400 ms in the lab)
    T->>S: START TRANSACTION WITH CONSISTENT SNAPSHOT + read G
    Note over S: commits keep flowing, snapshot frozen at G
    T->>R1: START REPLICA UNTIL G
    T->>R2: START REPLICA UNTIL G
    R1-->>T: stopped at G
    T->>R1: snapshot, START REPLICA
    R2-->>T: stopped at G (after r1 relays it)
    T->>R2: snapshot, START REPLICA
    par same chunk SQL on every snapshot
        T->>S: COUNT(*), BIT_XOR(row hashes) per chunk
        T->>R1: same
        T->>R2: same
    end
    Note over T: mismatch → row-by-row drill-down in the same snapshots
```

An illustrated walkthrough of every step (why RBR blinds pt-table-checksum, why
replicas stop before G is read, MySQL vs MariaDB commit ordering, the
binlog-in-InnoDB mapping, drill-down, confirmation, sync point reuse and
parallel slots, fix SQL, unattended runs, the strict-mode hazard) is in
[`docs/how-it-works.html`](docs/how-it-works.html).

* **Why the order matters:** stopping the replicas *before* reading G closes the
  race where a fast replica applies transactions past G before `UNTIL` is set.
  A replica can only have applied what the source had already committed.
* **Step 0** keeps the stopped window short (typically 50–400 ms in the lab
  under thousands of transactions per second). Without it, a lagging replica
  would sit stopped and fall further behind.
* **Chains work** (A→B→C): B stops after G, but G is already in B's binlog,
  so C can reach it too.
* **Always restarted:** whatever goes wrong (error, timeout, SIGINT/SIGTERM),
  stopped replicas are restarted and any `UNTIL` condition is cleared.

### One sync point for many tables

An InnoDB consistent snapshot covers the whole instance, not one table. So
the tool keeps a sync point after a table and checks the next tables with
it, until it is `--max-snapshot-age` old:
* Exceptions: `--source-lock`, whose lock covers one table, and the new,
  independent sync points that confirmation needs.
* The last confirmation sync point is kept for the next tables.
* `--reuse-sync-points=false` restores one sync point per table.

| 200 tables of 100 rows + the lab tables, under load | sync point per table | reused |
|---|---|---|
| MySQL 8.4 (204 tables) | 89.4s, 216 sync points | 13.8s, 13 sync points (12 for confirmation) |
| MariaDB 11.8, 3 GTID domains (206 tables) | 158.1s, 206 sync points | 1.3s, 1 sync point |

Every sync point stops the replica appliers, and on MariaDB reconnects the
replicas, so fewer sync points also means much less disturbance. A MariaDB
replica restarted with both threads stopped discards its relay logs and
fetches them again. In the lab, one sync point per table under write load
left a replica 49s behind; with reuse it kept up. The summary
line and the JSON `summary` report how many sync points the run took.

**The trade-off: metadata locks.** A snapshot transaction holds a shared
metadata lock on every table it has read, until it ends. With reuse, that
covers every table checked on the current sync point, not only the table
being checked.
* A DDL on such a table (an `ALTER`, an online schema change tool's
  cut-over `RENAME`) waits until the sync point is released, at most
  `--max-snapshot-age`.
* While it waits, new statements on that table queue behind it.
* The same was true before for the table being checked; reuse widens it to
  the recently checked tables. Use `--reuse-sync-points=false`, or a shorter
  `--max-snapshot-age`, where DDL is frequent.

**The tool never waits for DDL itself.**
* Its sessions use `lock_wait_timeout = --lock-wait-timeout` (2s).
* A table whose check hits a metadata lock timeout, or "table definition
  has changed" (error 1412, a table rebuilt after the snapshot), is checked
  again with a new sync point, up to three times, after the kept one is
  released.
* Confirmation releases the kept sync point before taking its own. On the
  replicas, the kept transaction could otherwise keep a replicated DDL, and
  so the catch-up, waiting.

In the lab:
* An `ALTER TABLE … FORCE` on the table being checked made it retry once on
  MySQL, with correct results.
* Without these safeguards, the first version deadlocked: the tool's own
  confirmation query waited behind the `ALTER`, which waited for the tool's
  kept snapshot.

### Source side: how exact is G?

| Source | How G is obtained | Exact? |
|---|---|---|
| MariaDB | `START TRANSACTION WITH CONSISTENT SNAPSHOT` + `BINLOG_GTID_POS(binlog_snapshot_file, binlog_snapshot_position)` | yes, lock-free |
| MariaDB, binlog in InnoDB (`binlog_storage_engine=innodb`, 12.3+) | snapshot + scan of `SHOW BINLOG EVENTS FROM <snapshot position>` (see below) | yes, lock-free |
| Percona Server | same + `Binlog_snapshot_gtid_executed` (auto-detected) | yes, lock-free |
| MySQL `--source-lock` | `LOCK TABLES t READ`, snapshot on a second connection, read `gtid_executed`, `UNLOCK` | yes |
| MySQL (default) | snapshot + `SELECT @@GLOBAL.gtid_executed` in **one round trip** | no: µs race window |

**Why MariaDB is exact.** The group-commit leader takes `LOCK_commit_ordered`
(`sql/log.cc`), advances the binlog position, then runs `commit_ordered()`
(InnoDB visibility) for the whole group, then releases it.
`ha_start_consistent_snapshot()` (`sql/handler.cc`) takes the same mutex. So a
snapshot sees whole commit groups, and `Binlog_snapshot_file`/`_position`
mark exactly where they end.

**Binlog in InnoDB.** `BINLOG_GTID_POS()` is refused in this mode
(`ER_NOT_AVAILABLE_WITH_ENGINE_BINLOG`, "and will not be" per the server's
test suite), but the snapshot position is still consistent. The tool:
1. reads `Gtid_Binlog_Pos` and the current file from `SHOW MASTER STATUS`;
2. scans `SHOW BINLOG EVENTS IN <file> FROM <snapshot position>`, which starts
   at the first GTID after the position, up to the current file. Later files
   can be listed already (preallocated) but can't be read.
3. builds G per domain:
   * the first GTID after the snapshot is `d-s-n` → G has `d-s-(n-1)`;
   * no event after the snapshot → the `Gtid_Binlog_Pos` entry.

The source-side dump thread stops after `d-s-(n-1)`. If that GTID doesn't exist
(a seq_no gap), it stops *before* `d-s-n` (`sql/sql_repl.cc`). Either way the
replica holds exactly what the snapshot sees.

**MariaDB replica check.** A sync point counts as exact only if every replica
stopped at exactly G's seq_no in every domain. Otherwise it is treated as
non-exact and mismatches are confirmed. That covers a seq_no gap in
binlog-in-InnoDB mode (seen in the lab: the replica correctly stops just before
the gap) and out-of-order GTIDs.

**MariaDB requires `gtid_strict_mode=ON`.** `UNTIL master_gtid_pos` is
evaluated by the *source's* dump thread, so each MariaDB sync point reconnects
the replicas (`STOP SLAVE` / `START SLAVE`). Without strict mode a domain can go
backwards, and a reconnect can then make the source re-send already applied
transactions. Reproduced in the lab *without the tool*: same-server
out-of-order GTIDs plus plain `STOP SLAVE; START SLAVE` broke replication with
a duplicate key after 18 reconnects. The tool refuses to run unless every node
has strict mode, or you pass `--allow-non-strict-gtid`.

**Why default MySQL can't be exact without a lock.**
`MYSQL_BIN_LOG::process_commit_stage_queue` (sql/binlog.cc) commits the group
in the storage engines first, then calls `gtid_state->update_commit_group()`.
For a moment a transaction is visible to new read views but not yet in
`gtid_executed`.

**What the tool does about it.** In this mode a mismatching chunk is only a
*suspect*. It is re-checked `--confirm` times (default 2) at new, independent
sync points. Only rows that differ **every** time are reported. Real drift
persists; a transaction caught in flight does not. In the lab, the hot tail of
a table receiving thousands of inserts per second was flagged at one sync point
and cleared by confirmation.

**Why `--source-lock` isn't the default.** It is exact, but `LOCK TABLES … READ`
waits behind any long transaction holding a metadata lock on the table. That
includes a stored procedure loop or a big batch transaction. *While it waits,
every new writer to that table queues behind it*, for up to
`--lock-wait-timeout`. Use it only on tables known to have short transactions.

### Checksums

* **Chunks:** `(lo, hi]` ranges on the PRIMARY key, or else on the first UNIQUE
  index with all columns NOT NULL. Boundaries come from the source snapshot, and
  the same SQL runs on every node in parallel.
* **Range predicates:** composite keys use the expanded, index-friendly form
  `(a > ?) OR (a = ? AND b > ?)`. Bound values keep their type (int, uint, the
  `DECIMAL` cast, binary), so nothing goes through a lossy string ↔ double
  comparison.
* **Row hash:** `MD5` over a length-prefixed binary encoding of every column, with
  NULL distinct from `''`, so `('ab','c')` and `('a','bc')` hash differently.
  The chunk value is `COUNT(*)` plus `BIT_XOR` of the 64-bit row hashes.
* **Normalisation:** `time_zone='+00:00'` for TIMESTAMP, JSON compared as text,
  BIT as numbers, spatial as WKB, optional `--float-precision` rounding.
* **Drill-down:** a mismatching chunk is compared row by row *inside the same
  snapshots*, so differences don't flicker. Each row is reported as
  `missing`, `extra` or `different` with its key.
* **Tables without a usable key** are checksummed as a single chunk, with no
  drill-down.
* **Adaptive chunk size:** like pt-table-checksum's `--chunk-time`, the size
  is tuned so one chunk takes about `--chunk-time` on the *slowest* node. The
  rate (rows/s) is a weighted average where older chunks decay by 0.75, the
  open-ended last chunk is ignored, and the size changes between batches only:
  at most ×2 per batch upward, immediately downward, within 100 and
  `--chunk-size-max`. `--chunk-time 0` keeps a fixed `--chunk-size`. In the lab
  (MySQL 8.4 under load, 1.28M rows) the size went 10k → 160k in four batches:
  51 chunks in 4.3s instead of 129 in 5.4s.

## Installation

Download a binary for Linux, macOS or Windows from the
[releases](https://github.com/lefred/m-table-checksum/releases) page
(checksums in `SHA256SUMS`), or build it with Go 1.24 or newer:

```
go build -o m-table-checksum ./cmd/m-table-checksum
```

`m-table-checksum --version` prints the version. A release is made by
pushing a tag: `git tag v0.1.0 && git push origin v0.1.0`
(`.github/workflows/release.yml`).

## Usage

```
m-table-checksum --source db1:3306 --discover --user checksum   # password from ~/.my.cnf or $MYSQL_PWD
m-table-checksum --source db1:3306 --replica db2:3306,db3:3306 --databases app --ignore-tables app.audit
m-table-checksum --source unix:/run/mysqld/mysqld.sock --replica db2:3306 --ssl-ca /etc/mysql/ca.pem
```

### Connections

* **Credentials,** in this order:
  1. the command line;
  2. the option file: `--defaults-file FILE`, otherwise `~/.my.cnf` if it
     exists, groups `[client]` then `[m-table-checksum]`, with `!include` and
     `!includedir` followed;
  3. `$MYSQL_PWD`.

  `--replica-user` and `--replica-password` (or `replica-user` and
  `replica-password` in the option file) are for replicas that use another
  account.
* **TLS:** `--ssl-mode` takes the mysql client's values: `DISABLED`,
  `PREFERRED` (the default: TLS when the server offers it, unverified),
  `REQUIRED`, `VERIFY_CA` and `VERIFY_IDENTITY`.
  * `--ssl-ca` (one or several CAs in one PEM file) alone means `VERIFY_CA`,
    as with the client.
  * `--ssl-cert` and `--ssl-key` give a client certificate.
  * Connections use TLS 1.2 or later.
* **Unix socket:** `--source` and `--replica` take `unix:/path` or `/path`.
  Discovered replicas always use TCP (`report_host`/`report_port`).
  Untested in the lab, whose servers run in containers; parsing is unit
  tested.

### One run per topology, recovery after a crash

* **Lock:** each run holds `<--state-dir>/<source>.lock` (default
  `~/.local/state/m-table-checksum`). A second run against the same source
  is refused: two runs would stop and start the same replicas' appliers.
* **Marker:** before each sync point, the run writes `<source>.sync`, naming
  the replicas it's about to stop. It removes the marker once they replicate
  again.
* **Recovery:** if the tool dies in between (SIGKILL, crash, power loss),
  the next run against that source finds the marker and the free lock. On
  each listed replica that doesn't replicate, it runs a plain
  `START REPLICA` / `START SLAVE`, which also clears the `UNTIL`, with a
  warning. `--recover=false` reports and stops instead.
* **SIGINT and SIGTERM** always restarted the replicas themselves; this
  covers the cases where the process gets no chance to.

`--discover` walks `SHOW REPLICAS` / `SHOW SLAVE HOSTS` recursively, which
needs `report_host`/`report_port` on the replicas.

Exit code: `0` in sync, `1` differences found, `2` errors.

```
TABLE                             CHUNKS       ROWS     TIME MAX_STALL  STATUS
DIFF  test.t1 chunk 1 ∞..(2000) on 127.0.0.1:13308: rows 2000 vs 2000, hash … (confirmed at 3 sync points)
        different id=999
test.t1                              248     494910   6.593s     606ms  DIFF chunks 127.0.0.1:13307:1 127.0.0.1:13308:2
```

`MAX_STALL` is the longest time a replica's applier was stopped for this table.

### Parallel workers

`--parallel N` (default 1, at most 32) runs N slots. Each slot checks a whole
table, keeping its own sync point for its next tables. Once no table is left
to start, idle slots help with the big tables still in progress.
* **Output order:** tables are reported as they finish, so not in name order.
* **Per-table checks:** the results, fix SQL and resume state are per table,
  as with `--parallel 1`.
* **Borrowed slots** close their sync point when done. That way, only a
  table's own slot holds a snapshot that has read the table, and that
  snapshot is released before confirmation and before a DDL retry.
* **Lab, race-detector build, under load, `--parallel 4` against 1:** same
  differences and fix files.
  * MySQL, 205 tables: 29.2s → 14.6s, as confirmation sync points overlap
    with other tables.
  * MariaDB, 207 tables: 6.2s → 6.0s, as the run is dominated by one
    1.28M-row table too small to split.

Within a big table:

* **Why each worker needs its own sync point:** a source can't cheaply give
  several connections exactly the same view, because commits keep flowing
  between them (that would need a commit block such as
  `BACKUP STAGE BLOCK_COMMIT` or `FLUSH TABLES WITH READ LOCK`).
* **Shared chunk cursor:** the workers take chunks from it. Boundaries only
  partition the key space, so they can come from any snapshot. What matters is
  that each chunk is checksummed on every node inside one worker's
  synchronised snapshots, so exactness, confirmation and drill-down work as
  before.
* **One sync point at a time:** each one stops and restarts the replica
  appliers, and leaves the other workers' open snapshots untouched.
* **Extra workers start only when they pay off:** only if the rest of the
  table is estimated to take at least 10 s for one worker, and at least 10×
  the sync points they add. The estimate comes from `TABLE_ROWS` and the
  measured rate. A small table costs one sync point, as with `--parallel 1`.
  Once workers share a table, chunks are handed out one at a time.
* **The cost:** more sync points, so more brief applier stops; `MAX_STALL`
  shows the longest. On MariaDB each sync point also reconnects the replicas.
  In the lab under load, a joining worker's sync point took about 1.5 s on
  MariaDB, against about 0.3 s on MySQL. Parallel workers pay off on large
  tables, those taking minutes rather than seconds.
* **Resume:** chunks complete out of order, so checkpoints record the
  contiguous prefix of completed chunks. Chunks completed beyond it are
  checked again by a resumed run.

Tested in the lab with a race-detector build and 2, 4 and 8 workers, under
load, on MySQL 8.4 and MariaDB 11.8 (3 GTID domains):
* The differences and fix files were identical to `--parallel 1`, and every
  MariaDB sync point was exact.
* A SIGKILL with four workers mid-table resumed with identical results.

The lab's tables (up to 2.56M rows, a few seconds) are too small to show
the speedup well:
* MySQL, 1.28M rows, before the start-up rule: 12.8 s → 7.7 s.
* MariaDB, 2.56M rows, at most 1.2×, as joining sync points ate the gain;
  with the start-up rule it now stays at one worker.

### Resumable runs

`--resume FILE` saves the run's progress in FILE. If the run stops (Ctrl-C,
SIGTERM, a crash, a lost connection, a table in error), running the same
command again continues it:

```
m-table-checksum --source db1:3306 --discover --fix-dir /tmp/fix --resume /tmp/mtc.state
# interrupted ... same command again:
RESUME /tmp/mtc.state: run started 2026-12-01T20:15:00Z, 4 table(s) done, test.zbig continues after chunk 32
```

* **Saved after every batch of chunks:** for the table in progress, the next
  key bound, the counters, the chunk size, and every mismatching chunk found
  so far, with its differing rows and fix SQL. Confirmation of those chunks
  still happens at the end of the table. The file is replaced atomically, so
  even SIGKILL leaves a usable state.
* **Two files:** FILE holds the run's identity and the checkpoints of
  unfinished tables, so it stays small. Each completed table, with its output
  and fix SQL, is appended once to `FILE.done` and synced. A line torn by a
  crash is ignored, and that table is checked again.
* **Completed tables are not checked again:** their report, warnings and fix
  SQL are replayed, so the final output, exit code and `--fix-dir` files cover
  the whole run. A table that ended in error isn't recorded as done; it's
  checked again, from its last checkpoint.
* **Run identity:** the file records the source, replicas, filters,
  `--float-precision`, drill-down and `--fix-dir`. Resuming with different
  settings is refused; remove the file to start over. If an unfinished
  table's schema changed since, that table starts over.
* **Start fresh:** a run that finishes without errors marks the file finished,
  so the next run with the same FILE starts a new one.
* **Older results:** results of tables completed earlier reflect the data at
  the time they were checked.

Tested in the lab, under load:
* a run interrupted by SIGINT twice, once while confirming suspects;
* a run killed with SIGKILL in the middle of a 640k-row table, resumed from
  chunk 32 with the two suspect chunks it had already found.

Both ended with the same differences and byte-identical fix files as an
uninterrupted run.

### Fix SQL

`--fix-dir DIR` writes one file per replica, `DIR/<host>_<port>.sql`. Each file
holds the statements that turn that replica's differing rows into the
source's rows. A file is written for every replica, even one with no
differences, so a stale file from an earlier run is never applied by mistake.
The tool never runs the files itself.

```
m-table-checksum --source db1:3306 --discover --fix-dir /tmp/fix
mysql -h db2 -u admin < /tmp/fix/db2_3306.sql     # on that replica only
```

* **Per replica, outside the binlog:** each file starts with
  `SET SESSION sql_log_bin = 0`. Every replica is compared with the source
  directly, so in a chain A → B → C, B and C each get their own file.
  Fixing through the source, as pt-table-sync does, doesn't work under RBR:
  rewriting a row with the values it already has logs no row event.
* **Values at the sync point:** rows are set to the source's values inside the
  snapshot where the difference was found, at GTID G, which is named in a
  comment above each chunk. Under RBR those values are the before-image that
  later replicated events expect, so replication keeps working.
* **Guarded:** a statement changes a row only if the replica row is still in
  the state seen at G:
  * `INSERT … SELECT … WHERE NOT EXISTS` for missing rows;
  * `UPDATE` / `DELETE … AND MD5(<row>) = '<hash at G>'` for different and
    extra rows.

  0 rows affected means the row changed since the check: run the check again.
  Applying a file twice is harmless.
* **Order:** deletes first, then updates, then inserts. An extra row can hold
  a unique value that a missing row needs.
* **Byte-exact literals, rendered by the server:**
  * strings as `_charset X'…'`, so there's no charset conversion and key
    lookups keep the column collation and use the index;
  * binary as `X'…'`, numbers as text;
  * temporal values quoted, in `time_zone='+00:00'`, which the file sets;
  * JSON through `CAST(… AS JSON)`, spatial through `ST_GeomFromWKB(…, srid)`;
  * generated columns are skipped.
* **Not fixed (a comment says why):** tables without a usable key, schema
  differences, and rows that couldn't be read back.
* **Requirements:** the account running a file needs privileges to set
  `sql_log_bin`, with `read_only` / `super_read_only` off. Triggers and foreign
  keys on the replica apply as usual.

Tested in the lab under load, on MySQL 8.4 and MariaDB 11.8 (3 GTID domains):
* 152 and 603 statements applied; the re-check left only the keyless table.
* A second table covered binary and DECIMAL keys, an empty binary key, latin1
  text, BIT, ENUM, SET, YEAR, TIME, DATE, FLOAT, POINT and a generated column:
  all round-trip.
* Replication kept running throughout.

### JSON output

`--output json` writes one JSON object per line (JSON Lines) on stdout and
nothing else (`--verbose` progress stays on stderr). Each object has a `type`:

| `type` | Fields |
|---|---|
| `node` | `role` (source/replica), `addr`, `flavor`, `version`, `binlog_in_innodb` |
| `warning` | `table` (empty for global warnings), `message` |
| `table` | `table`, `status` (`ok`, `diff`, `schema_diff`, `error`), `error`, `error_replica`, `key_columns`, `chunks`, `rows`, `time_ms`, `max_stall_ms`, `sync_points`, `exact`, `chunk_size`, `schema_diffs`, `diffs` |
| `resume` | `state`, `started`, `tables_done`, `partial` (tables continuing from a checkpoint, with `chunks_done`) |
| `fix` | `replica`, `file`, `statements` (with `--fix-dir`) |
| `summary` | `tables`, `differences`, `warnings`, `errors`, `sync_points`, `exit_code` |
| `error` | `message` (fatal error before any table was checked) |

Each entry of `diffs` is one mismatching chunk on one replica:
* `replica`, `chunk`
* `lo`, `hi`: the `(lo, hi]` key range, with `null` meaning unbounded
* `source`, `replica_sum`: `count` and `hash`
* `sync_points`: at how many sync points it mismatched
* `drilldown`
* `rows`: `kind` plus the `key` values, in `key_columns` order
* `rows_total`

Key values are typed: integers are numbers, binary values are `0x…` hex
strings, and everything else, DECIMAL included, is a string. Hashes are hex
strings, because 64-bit integers aren't safe in every JSON consumer. `rows` is
limited by `--max-diff-rows`.

```
m-table-checksum --source db1:3306 --discover --output json |
  jq -c 'select(.type=="table" and .status=="diff") | .table as $t | .diffs[] | {table: $t, replica, rows}'
```

Main options: `--chunk-time` (0.5s, see below), `--chunk-size` (10000, the
starting size), `--chunk-size-max` (200000), `--batch` (16 chunks per round),
`--max-snapshot-age` (30s, limits undo/purge growth from long snapshots),
`--sync-timeout` (60s), `--confirm` (2), `--source-lock`, `--no-drilldown`
(`--drilldown=false`), `--output` (`text` or `json`), `--fix-dir`, `--resume`,
`--parallel` (1), `--reuse-sync-points` (true), `--lock-wait-timeout` (2s),
`--max-lag` (1s), `--max-load` (`Threads_running=25`), `--critical-load`
(`Threads_running=50`), `--pause-file`, `--defaults-file`, `--ssl-mode`,
`--ssl-ca`, `--ssl-cert`, `--ssl-key`, `--replica-user`, `--replica-password`,
`--state-dir`, `--recover` (true), `--verbose`.

### Privileges (not yet verified with a minimal account; the lab uses root)

* **All nodes:** `SELECT` on the checked schemas, plus `REPLICATION CLIENT`
  (MariaDB: `SLAVE MONITOR`/`BINLOG MONITOR`) to read replication status and
  GTID positions.
* **Replicas:** `REPLICATION_SLAVE_ADMIN` (MariaDB: `REPLICATION SLAVE ADMIN`)
  to stop and start the applier.
* **Source:** `REPLICATION SLAVE` for `--discover`, and `LOCK TABLES` for
  `--source-lock`.

## Requirements and limits

* **GTID required:** `gtid_mode=ON`, or MariaDB `MASTER_USE_GTID` with
  `gtid_strict_mode=ON`.
* **One writer per MariaDB GTID domain**, as MariaDB requires. A different
  server_id writing in a domain was handled correctly in the lab, but isn't a
  supported setup.
* **Galera** (wsrep) is not covered.
* **Topology:** default replication channel only (no multi-source). Every node
  must be the same flavor (MySQL→MySQL or MariaDB→MariaDB).
* **Tables:** InnoDB only; other engines are skipped with a warning.
* **Replication filters** (`replicate-ignore-*`) show up as differences.
* **Delayed replicas** (`SOURCE_DELAY`) will time out.
* **Replicas must be stoppable for a few hundred ms per sync point.** If
  that's impossible (some managed services), an in-band mode is still to be
  written: checksum on the source, `WAIT_FOR_EXECUTED_GTID_SET` on the replica,
  optimistic compare plus confirmation.

### Load protection

As in pt-table-checksum, before each batch of chunks and before each sync
point:
* `--max-lag` (1s): pause while a replica lags more than this, or doesn't
  replicate. Lag is read with no sync point in progress, so the tool's own
  applier stops don't count.
* `--max-load` (`Threads_running=25`): pause while a status variable of any
  node is above the limit. Several can be given:
  `Threads_running=25,Threads_connected=500`.
  * Every node is checked, because the checksum queries run on the replicas
    too.
  * A limit the server is already above at start becomes 20% above the
    current value, with a warning.
* `--critical-load` (`Threads_running=50`): abort the run (exit 2; a
  `--resume` file stays resumable).
* `--pause-file FILE`: pause while FILE exists.

A paused worker releases its sync point first, so a long pause holds neither
metadata locks nor an old snapshot. Pauses are reported on stderr. The JSON
summary has `paused_ms`.

Lab, under load:
* Stopping a replica's applier for 6s paused the run ("replication not
  running") until it caught up.
* A pause file paused it for exactly as long as the file existed.
* `--critical-load Threads_running=1` aborted it.

### Roadmap

Nothing planned. See the README's limits above for what is out of scope.

## Lab

`lab/lab.sh <flavor> <command>` builds a source → r1 → r2 RBR/GTID chain with
podman or docker (`RT=docker`). Flavors:
* `mysql` (8.4)
* `percona` (Percona Server 8.4)
* `mariadb` (11.8)
* `mariadb-engine` (13.0, binlog stored in InnoDB)

`DATADIR=/bigger/disk` keeps the servers' datadirs there; they are removed by
`down`.

`lab/regress.sh [flavor...]` is the end-to-end regression suite. For each
flavor, it builds the chain and injects known drift under write load:
the `drift` and `bigdrift` sets, plus rows in 50 small tables and in a
160k-row table. Then it checks that:
* the default run, `--parallel 4`, `--reuse-sync-points=false`,
  `--source-lock` (MySQL and Percona), a run paused by `--pause-file`, and a
  run killed with SIGKILL and resumed all report exactly the injected rows;
* sync points are exact where they should be;
* a table rebuilt during its check neither hangs nor loses its differences;
* `--max-lag` pauses while a replica's applier is stopped;
* TLS works with `REQUIRED`, `VERIFY_CA` and `VERIFY_IDENTITY`, and an
  unrelated CA is refused. `lab.sh up` creates a lab CA and a certificate
  per server, covering 127.0.0.1, localhost and the container name;
* credentials are read from `--defaults-file`, and `--password` overrides
  them;
* a second run on the same source is refused;
* a replica left stopped by a run that died during a sync point is
  restarted;
* the `--fix-dir` files, once applied, leave only the keyless table
  different;
* replication still runs.

The regular scenarios use `--max-lag 30s`: the lab's MariaDB replicas
hover a few seconds behind three writers, and `--max-lag 1s` would rightly
hold them for minutes.

`RACE=1` uses a race-detector build. Exit code 0 means everything passed.

```
lab/lab.sh mariadb up && lab/lab.sh mariadb seed
THROTTLE=0.0005 DOMAINS="0 1 2" GAPS=1 lab/lab.sh mariadb load   # writers in 3 GTID domains
lab/lab.sh mariadb drift                                         # sql_log_bin=0 corruption
lab/lab.sh mariadb run --verbose
lab/lab.sh mariadb stop_load; lab/lab.sh mariadb down
```

Options and extra commands:
* `STRICT=0` turns `gtid_strict_mode` off (MariaDB).
* `GAPS=1` makes the domain 2 writer jump seq_no forward every 50 transactions.
* `THROTTLE` is a sleep per load iteration, so the replicas keep up.
* `ooo` (needs `STRICT=0`) injects out-of-order GTIDs in domain 1 from another
  server_id.
* `holes` (needs `STRICT=0`, with `GAPS=1` load) logs same-server GTIDs back
  inside the gaps.
* `bigdrift` corrupts hundreds of rows across every column type (different,
  missing and extra), outside the rows the load touches.
* `apply DIR` runs the `--fix-dir` files on r1 and r2 and counts the rows each
  file fixed.

`drift` injects six differences (eight on MariaDB):
* t1 on r2: two `different` rows
* t1 on r1: `''` vs NULL
* t2: a `missing` row on r2 and an `extra` row on r1
* t3: an extra row on r1 (keyless table)
* MariaDB only: a `different` row in `dom1` (domain 1) on r2, and a `missing`
  row in `dom2` (domain 2) on r1

### Results so far

| Scenario | Load | Result |
|---|---|---|
| MySQL 8.4, lock-free | ~1.5–8.5k trx/s | all 6 found in every run, nothing else. In-flight artifacts seen and cleared by confirmation |
| MariaDB 11.8, 1 domain | ~13k trx/s | all 6 found, every sync point exact |
| MariaDB 11.8, 3 domains, strict mode, gaps in domain 2 | ~4.8k trx/s | all 8 found in 2 runs, 81/81 sync points exact |
| MariaDB 11.8, strict off, out-of-order GTIDs from another server_id | ~5k trx/s | all 8 found. Under stress, 4 sync points had an out-of-order GTID as the domain position, all handled exactly |
| MariaDB 11.8, strict off, same-server out-of-order GTIDs | | **replication broke** (duplicate key) under repeated reconnects, also with plain `STOP/START SLAVE` and no tool. Hence the strict-mode requirement |
| MariaDB 13.0, binlog in InnoDB, 3 domains, gaps | ~5k trx/s | all 8 found in 2 runs, all exact. Stress: 1152 sync points, the 13 that landed on a gap were flagged non-exact (correctly, replica stopped before the gap), no false positives |

## Layout

```
cmd/m-table-checksum   CLI, orchestration, confirmation of suspects, report
internal/snapshot      GTID-synchronised snapshot protocol (MySQL, Percona, MariaDB)
internal/checksum      table metadata, chunking, checksum SQL, drill-down
internal/node          connections, flavor/version detection, replication status
lab/                   container test lab
```

## License

Copyright (C) 2026 Frédéric Descamps - lefred

m-table-checksum is free software, released under the GNU General Public
License version 2. See [LICENSE](LICENSE).
