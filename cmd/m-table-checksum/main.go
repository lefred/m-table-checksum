// m-table-checksum
// Copyright (C) 2026 Frédéric Descamps - lefred
//
// This program is free software; you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation; version 2 of the License.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program; if not, write to the Free Software
// Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston, MA 02110-1301 USA.

// m-table-checksum verifies that MySQL / MariaDB replicas hold the same data
// as their source, with row-based replication. See README.md for the design.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-sql-driver/mysql"

	"m-table-checksum/internal/checksum"
	"m-table-checksum/internal/node"
	"m-table-checksum/internal/snapshot"
)

type listFlag []string

func (l *listFlag) String() string { return strings.Join(*l, ",") }
func (l *listFlag) Set(v string) error {
	for _, s := range strings.Split(v, ",") {
		if s = strings.TrimSpace(s); s != "" {
			*l = append(*l, s)
		}
	}
	return nil
}
func (l listFlag) set() map[string]bool {
	m := map[string]bool{}
	for _, s := range l {
		m[s] = true
	}
	return m
}

type config struct {
	source         string
	replicas       listFlag
	discover       bool
	user, password string
	repUser        string // replicas, when they use another account
	repPassword    string
	defaultsFile   string
	tls            node.TLSOpts
	filter         checksum.Filter
	chunkSize      int
	chunkSizeMax   int
	chunkTime      time.Duration
	batch          int
	maxSnapAge     time.Duration
	snap           snapshot.Options
	retries        int
	allowNonStrict bool
	confirm        int
	drilldown      bool
	maxDiffRows    int
	ck             checksum.Options
	verbose        bool
	output         string
	fixDir         string
	resume         string
	parallel       int
	reuse          bool
	maxLag         time.Duration
	maxLoad        string
	critLoad       string
	pauseFile      string
	stateDir       string
	recover        bool
}

// version is set at build time: -ldflags "-X main.version=v1.2.3".
var version = "dev"

func main() { os.Exit(run()) }

// connOptions completes the connection settings: command line first, then
// the option file (--defaults-file, else ~/.my.cnf), then $MYSQL_PWD.
func (c *config) connOptions() error {
	explicit := map[string]bool{}
	flag.Visit(func(f *flag.Flag) { explicit[f.Name] = true })
	file := c.defaultsFile
	if file == "" {
		if home, err := os.UserHomeDir(); err == nil {
			if _, err := os.Stat(home + "/.my.cnf"); err == nil {
				file = home + "/.my.cnf"
			}
		}
	}
	if file != "" {
		opts, err := node.OptionFile(file, "client", "m-table-checksum")
		if err != nil {
			return fmt.Errorf("option file: %w", err)
		}
		for name, dst := range map[string]*string{
			"user": &c.user, "password": &c.password, "replica-user": &c.repUser, "replica-password": &c.repPassword,
			"ssl-mode": &c.tls.Mode, "ssl-ca": &c.tls.CA, "ssl-cert": &c.tls.Cert, "ssl-key": &c.tls.Key,
		} {
			if v, ok := opts[name]; ok && v != "" && !explicit[name] {
				*dst = v
			}
		}
	}
	if c.password == "" {
		c.password = os.Getenv("MYSQL_PWD")
	}
	return c.tls.Check()
}

func (c *config) srcOpts() node.ConnOpts {
	return node.ConnOpts{User: c.user, Password: c.password, TLS: c.tls}
}

// repOpts: the replicas' account, the source's by default.
func (c *config) repOpts() node.ConnOpts {
	o := c.srcOpts()
	if c.repUser != "" {
		o.User = c.repUser
		o.Password = c.repPassword
	}
	if c.repPassword != "" {
		o.Password = c.repPassword
	}
	return o
}

func run() int {
	var c config
	var dbs, idbs, tbls, itbls listFlag
	flag.StringVar(&c.source, "source", "", "source server host:port (required)")
	flag.Var(&c.replicas, "replica", "replica host:port (repeatable or comma separated)")
	flag.BoolVar(&c.discover, "discover", false, "recursively discover replicas with SHOW REPLICAS (needs report_host)")
	flag.StringVar(&c.user, "user", "root", "user")
	flag.StringVar(&c.password, "password", "", "password (else from the option file, else $MYSQL_PWD)")
	flag.StringVar(&c.repUser, "replica-user", "", "user on the replicas (default: --user)")
	flag.StringVar(&c.repPassword, "replica-password", "", "password on the replicas (default: --password)")
	flag.StringVar(&c.defaultsFile, "defaults-file", "", "read options from this file only (default: ~/.my.cnf if it exists; groups [client] and [m-table-checksum])")
	flag.StringVar(&c.tls.Mode, "ssl-mode", "", "DISABLED, PREFERRED, REQUIRED, VERIFY_CA or VERIFY_IDENTITY (default: PREFERRED, VERIFY_CA with --ssl-ca)")
	flag.StringVar(&c.tls.CA, "ssl-ca", "", "CA certificate(s), PEM")
	flag.StringVar(&c.tls.Cert, "ssl-cert", "", "client certificate, PEM")
	flag.StringVar(&c.tls.Key, "ssl-key", "", "client key, PEM")
	flag.Var(&dbs, "databases", "only these databases")
	flag.Var(&idbs, "ignore-databases", "skip these databases")
	flag.Var(&tbls, "tables", "only these tables (db.table)")
	flag.Var(&itbls, "ignore-tables", "skip these tables (db.table)")
	flag.IntVar(&c.chunkSize, "chunk-size", 10000, "rows per chunk (initial size when --chunk-time is set)")
	flag.DurationVar(&c.chunkTime, "chunk-time", 500*time.Millisecond, "adapt the chunk size so one chunk takes this long on the slowest node (0: fixed --chunk-size)")
	flag.IntVar(&c.chunkSizeMax, "chunk-size-max", 200000, "upper limit for the adaptive chunk size (drill-down holds a chunk's row hashes in memory)")
	flag.IntVar(&c.batch, "batch", 16, "chunks checksummed per round (source boundaries computed first)")
	flag.DurationVar(&c.maxSnapAge, "max-snapshot-age", 30*time.Second, "re-synchronise snapshots after this long (bounds undo/purge lag)")
	flag.BoolVar(&c.snap.SourceLock, "source-lock", false, "MySQL source: exact sync point with LOCK TABLES t READ (blocks writers to t while waiting)")
	flag.DurationVar(&c.snap.LockWaitTimeout, "lock-wait-timeout", 2*time.Second, "max wait for a metadata lock (a pending DDL) in the tool's sessions, and for the table lock of --source-lock; the table is then retried")
	flag.DurationVar(&c.maxLag, "max-lag", time.Second, "pause while a replica lags more than this, or does not replicate (0: off)")
	flag.StringVar(&c.maxLoad, "max-load", "Threads_running=25", "pause while a status variable of a node is above this, e.g. Threads_running=25,Threads_connected=500 (empty: off)")
	flag.StringVar(&c.critLoad, "critical-load", "Threads_running=50", "abort the run when a status variable of a node is above this (empty: off)")
	flag.StringVar(&c.pauseFile, "pause-file", "", "pause while this file exists")
	flag.StringVar(&c.stateDir, "state-dir", defaultStateDir(), "lock and sync point marker per source: one run per topology, and recovery after a crash")
	flag.BoolVar(&c.recover, "recover", true, "restart replicas left stopped by a run that died during a sync point (false: report and stop)")
	flag.BoolVar(&c.reuse, "reuse-sync-points", true, "keep a sync point for the next tables until --max-snapshot-age (see README: metadata locks)")
	flag.BoolVar(&c.allowNonStrict, "allow-non-strict-gtid", false, "MariaDB: run even with gtid_strict_mode=OFF (see README)")
	flag.IntVar(&c.confirm, "confirm", 2, "re-checks of a mismatching chunk at new sync points when the sync point was not exact")
	flag.DurationVar(&c.snap.SyncTimeout, "sync-timeout", 60*time.Second, "max wait for a replica to reach the source GTID")
	flag.IntVar(&c.retries, "retries", 5, "snapshot synchronisation attempts per segment")
	flag.BoolVar(&c.drilldown, "drilldown", true, "on a chunk mismatch, find the differing rows")
	flag.IntVar(&c.maxDiffRows, "max-diff-rows", 20, "rows reported per mismatching chunk")
	flag.IntVar(&c.ck.FloatPrecision, "float-precision", -1, "ROUND() FLOAT/DOUBLE to N decimals before hashing (-1: off)")
	flag.BoolVar(&c.verbose, "verbose", false, "progress on stderr")
	flag.StringVar(&c.output, "output", "text", "output format: text, or json (one JSON object per line)")
	flag.IntVar(&c.parallel, "parallel", 1, "workers per table, each with its own sync point (more applier stops, see README)")
	flag.StringVar(&c.resume, "resume", "", "save progress to this file and, if it holds an unfinished run with the same settings, continue it")
	flag.StringVar(&c.fixDir, "fix-dir", "", "write one SQL file per replica into this directory, turning its differing rows into the source's (see README)")
	showVersion := flag.Bool("version", false, "print the version and exit")
	flag.Parse()
	if *showVersion {
		fmt.Println("m-table-checksum", version)
		return 0
	}
	c.filter = checksum.Filter{Databases: dbs.set(), IgnoreDatabases: idbs.set(), Tables: tbls.set(), IgnoreTables: itbls.set()}
	if err := c.connOptions(); err != nil {
		fmt.Fprintln(os.Stderr, "ERROR:", err)
		return 2
	}
	if c.source == "" || c.chunkSize < 1 || c.chunkSizeMax < 1 || c.chunkTime < 0 || c.batch < 1 || c.parallel < 1 || c.parallel > 32 {
		flag.Usage()
		return 2
	}

	rp, err := newReporter(c.output, os.Stdout, c.maxDiffRows)
	if err != nil {
		fmt.Fprintln(os.Stderr, "ERROR:", err)
		return 2
	}
	if c.fixDir != "" {
		if !c.drilldown {
			fmt.Fprintln(os.Stderr, "ERROR: --fix-dir needs the row drill-down (--drilldown)")
			return 2
		}
		if err := os.MkdirAll(c.fixDir, 0o755); err != nil {
			fmt.Fprintln(os.Stderr, "ERROR:", err)
			return 2
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	ck, err := newChecker(ctx, c, rp)
	if err != nil {
		fmt.Fprintln(os.Stderr, "ERROR:", err)
		rp.fatal(err)
		return 2
	}
	defer ck.close()
	if c.resume != "" {
		st, note, err := openState(c.resume, ck.runKey())
		if err != nil {
			fmt.Fprintln(os.Stderr, "ERROR:", err)
			rp.fatal(err)
			return 2
		}
		if note != "" {
			fmt.Fprintln(os.Stderr, "#", note)
		}
		ck.state = st
	}
	return ck.run(ctx)
}

type checker struct {
	cfg  config
	rep  reporter
	src  *node.Node
	reps []*node.Node
	// mu guards the counters, the reporter and the fix files: tables are
	// checked concurrently (--parallel).
	mu       sync.Mutex
	warnings int
	errors   int
	diffs    int
	fixes    []fixFile // per replica, with --fix-dir

	state     *runState    // --resume
	stMu      sync.Mutex   // guards state and its file
	syncMu    sync.Mutex   // one sync point at a time (they stop/start the appliers)
	syncCost  atomic.Int64 // longest sync point so far, ns (read without syncMu)
	syncCount atomic.Int64 // sync points taken by the whole run

	// --parallel slots: each checks one table at a time, or helps a big one,
	// and keeps its own sync point for the next tables.
	slots     []*slot
	pool      chan *slot
	queueDone atomic.Bool // every table has been handed to a slot

	th        *throttle
	guard     *guard
	runCancel context.CancelFunc
	abortOnce sync.Once
	abortErr  error
}

func (ck *checker) nodes() []*node.Node { return append([]*node.Node{ck.src}, ck.reps...) }

// abort stops the whole run (--critical-load): tables in progress end in
// error, nothing new starts, and the run exits with 2 without being marked
// finished in the --resume state.
func (ck *checker) abort(err error) {
	ck.abortOnce.Do(func() {
		ck.mu.Lock()
		ck.abortErr = err
		ck.mu.Unlock()
		fmt.Fprintln(os.Stderr, "ERROR: aborting:", err)
		if ck.runCancel != nil {
			ck.runCancel()
		}
	})
}

// slot is a worker that keeps a sync point across tables: an InnoDB snapshot
// covers the whole instance, so one sync point serves every table until
// --max-snapshot-age (not with --source-lock, whose lock is per table).
// Only the goroutine holding the slot uses it.
type slot struct {
	id     int
	shared *snapshot.Snapshot
}

func (ck *checker) reusable() bool { return ck.cfg.reuse && !ck.cfg.snap.SourceLock }

// keep makes snap the slot's sync point for the next tables (closing the
// previous one), or closes it when sync points cannot be reused.
func (ck *checker) keep(sl *slot, snap *snapshot.Snapshot) {
	if sl.shared != nil && sl.shared != snap {
		sl.shared.Close()
	}
	sl.shared = nil
	if ck.reusable() && snap != nil {
		sl.shared = snap
	} else if snap != nil {
		snap.Close()
	}
}

func (ck *checker) drop(sl *slot) { ck.keep(sl, nil) }

// fresh returns the slot's sync point if it can still be used.
func (ck *checker) fresh(sl *slot) *snapshot.Snapshot {
	if sl.shared != nil && time.Since(sl.shared.Taken) < ck.cfg.maxSnapAge {
		return sl.shared
	}
	ck.drop(sl)
	return nil
}

func newChecker(ctx context.Context, c config, rp reporter) (*checker, error) {
	ck := &checker{cfg: c, rep: rp}
	var err error
	if ck.src, err = node.Open(ctx, c.source, c.srcOpts()); err != nil {
		return nil, err
	}
	// Before looking for replicas: one run per topology, and replicas left
	// stopped by a run that died must replicate again first (a stopped
	// replica is not listed by SHOW REPLICAS, so discovery would miss it).
	if ck.guard, err = newGuard(c.stateDir, c.source); err != nil {
		ck.close()
		return nil, err
	}
	if err := ck.recover(ctx); err != nil {
		ck.close()
		return nil, err
	}
	seen := map[string]bool{c.source: true}
	add := func(addr string) error {
		if seen[addr] {
			return nil
		}
		seen[addr] = true
		n, err := node.Open(ctx, addr, c.repOpts())
		if err != nil {
			return err
		}
		ck.reps = append(ck.reps, n)
		return nil
	}
	for _, r := range c.replicas {
		if err := add(r); err != nil {
			ck.close()
			return nil, err
		}
	}
	if c.discover {
		queue := []*node.Node{ck.src}
		queue = append(queue, ck.reps...)
		for len(queue) > 0 {
			n := queue[0]
			queue = queue[1:]
			hosts, err := n.ReplicaHosts(ctx)
			if err != nil {
				ck.close()
				return nil, err
			}
			before := len(ck.reps)
			for _, h := range hosts {
				if err := add(h); err != nil {
					ck.close()
					return nil, err
				}
			}
			queue = append(queue, ck.reps[before:]...)
		}
	}
	if len(ck.reps) == 0 {
		ck.close()
		return nil, errors.New("no replica given (use --replica or --discover)")
	}
	// per node: a snapshot connection per worker, plus control connections
	for _, n := range append([]*node.Node{ck.src}, ck.reps...) {
		n.DB.SetMaxOpenConns(max(16, 2*c.parallel+8))
		n.LockWait = c.snap.LockWaitTimeout
	}
	if err := ck.preflight(ctx); err != nil {
		ck.close()
		return nil, err
	}
	if ck.th, err = newThrottle(ctx, ck); err != nil {
		ck.close()
		return nil, err
	}
	return ck, nil
}

func (ck *checker) close() {
	for _, sl := range ck.slots {
		ck.drop(sl)
	}
	defer ck.guard.close()
	if ck.src != nil {
		ck.src.Close()
	}
	for _, r := range ck.reps {
		r.Close()
	}
}

func (ck *checker) logf(format string, a ...any) {
	if ck.cfg.verbose {
		fmt.Fprintf(os.Stderr, "# "+format+"\n", a...)
	}
}

// warnf reports a warning that belongs to no table.
func (ck *checker) warnf(format string, a ...any) {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	ck.warnings++
	ck.rep.warn("", fmt.Sprintf(format, a...))
}

// tableWarn reports a table's warning, also kept with the table (--resume).
func (ck *checker) tableWarn(out *tableOut, format string, a ...any) {
	msg := fmt.Sprintf(format, a...)
	ck.mu.Lock()
	defer ck.mu.Unlock()
	ck.warnings++
	out.warnings = append(out.warnings, msg)
	ck.rep.warn(out.name, msg)
}

func (ck *checker) preflight(ctx context.Context) error {
	s := ck.src
	ck.rep.node("source", s)
	for _, r := range ck.reps {
		ck.rep.node("replica", r)
		if r.Flavor != s.Flavor {
			return fmt.Errorf("%s is %s but source is %s: mixed MySQL/MariaDB topologies are not supported", r, r.Flavor, s.Flavor)
		}
		st, err := r.ReplicaStatus(ctx, r.DB)
		if err != nil {
			return err
		}
		if st == nil {
			return fmt.Errorf("%s is not a replica", r)
		}
		if node.SQLRunning(st) != "Yes" || node.IORunning(st) != "Yes" {
			return fmt.Errorf("%s: replication is not running", r)
		}
		if r.Flavor == node.MariaDB && strings.EqualFold(st["Using_Gtid"], "No") {
			return fmt.Errorf("%s: MASTER_USE_GTID is required", r)
		}
	}
	if s.Flavor == node.MariaDB {
		// Each MariaDB sync point reconnects the replicas (UNTIL master_gtid_pos
		// is evaluated by the source's dump thread). Without gtid_strict_mode a
		// domain can go backwards, and a reconnect can then re-send or skip
		// transactions: replication breaks (seen in the lab with plain
		// STOP SLAVE; START SLAVE too, the tool only makes it more frequent).
		var loose []string
		for _, n := range append([]*node.Node{s}, ck.reps...) {
			var strict int
			if err := n.DB.QueryRowContext(ctx, "SELECT @@GLOBAL.gtid_strict_mode").Scan(&strict); err != nil {
				return err
			}
			if strict == 0 {
				loose = append(loose, n.Addr)
			}
		}
		if len(loose) > 0 {
			if !ck.cfg.allowNonStrict {
				return fmt.Errorf("gtid_strict_mode is OFF on %s: every sync point reconnects the replicas, which is unsafe "+
					"if a GTID domain ever goes backwards (replication can re-apply or skip transactions). "+
					"Enable gtid_strict_mode, or pass --allow-non-strict-gtid", strings.Join(loose, ", "))
			}
			ck.warnf("gtid_strict_mode is OFF on %s: replica reconnects are unsafe with out-of-order GTIDs", strings.Join(loose, ", "))
		}
	}
	if s.Flavor == node.MySQL {
		for _, n := range append([]*node.Node{s}, ck.reps...) {
			var mode string
			if err := n.DB.QueryRowContext(ctx, "SELECT @@GLOBAL.gtid_mode").Scan(&mode); err != nil {
				return err
			}
			if mode != "ON" {
				return fmt.Errorf("%s: gtid_mode must be ON (is %s)", n, mode)
			}
		}
		// Errant transactions: GTIDs on a replica that never came from the source.
		for _, r := range ck.reps {
			var rset, errant string
			if err := r.DB.QueryRowContext(ctx, "SELECT @@GLOBAL.gtid_executed").Scan(&rset); err != nil {
				return err
			}
			if err := s.DB.QueryRowContext(ctx, "SELECT GTID_SUBTRACT(?, @@GLOBAL.gtid_executed)", rset).Scan(&errant); err != nil {
				return err
			}
			if errant != "" {
				ck.warnf("%s has errant transactions: %s", r, strings.ReplaceAll(errant, "\n", ""))
			}
		}
	}
	ck.rep.nodesDone()
	return nil
}

func (ck *checker) run(ctx context.Context) int {
	ctx, ck.runCancel = context.WithCancel(ctx)
	defer ck.runCancel()
	tables, err := checksum.ListTables(ctx, ck.src.DB, ck.cfg.filter)
	if err != nil {
		fmt.Fprintln(os.Stderr, "ERROR:", err)
		return 2
	}
	if st := ck.state; st != nil && st.resumed {
		info := resumeInfo{State: st.path, Started: st.Started.Format(time.RFC3339), TablesDone: len(st.Done)}
		for _, name := range sortedKeys(func() map[string]bool {
			m := map[string]bool{}
			for k := range st.Partial {
				m[k] = true
			}
			return m
		}()) {
			info.Partial = append(info.Partial, partialInfo{name, st.Partial[name].Chunks})
		}
		ck.rep.resume(info)
	}
	ck.rep.start()
	ck.pool = make(chan *slot, ck.cfg.parallel)
	for i := 0; i < ck.cfg.parallel; i++ {
		sl := &slot{id: i}
		ck.slots = append(ck.slots, sl)
		ck.pool <- sl
	}
	var wg sync.WaitGroup
dispatch:
	for _, t := range tables {
		full := t[0] + "." + t[1]
		if d := ck.doneTable(full); d != nil {
			ck.replay(d)
			continue
		}
		var sl *slot
		select {
		case <-ctx.Done():
			break dispatch
		case sl = <-ck.pool:
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { ck.pool <- sl }()
			ck.finish(ck.table(ctx, sl, t[0], t[1]))
		}()
	}
	ck.queueDone.Store(true)
	wg.Wait()
	for _, sl := range ck.slots {
		ck.drop(sl) // release the kept sync points (and their metadata locks)
	}
	if ck.state != nil && ctx.Err() == nil && ck.errors == 0 {
		ck.stMu.Lock()
		ck.state.Finished = true
		ck.state.Partial = nil
		ck.stMu.Unlock()
		ck.saveState()
	}
	if err := ck.writeFixes(); err != nil {
		fmt.Fprintln(os.Stderr, "ERROR:", err)
		ck.rep.fatal(err)
		ck.errors++
	}
	if ck.abortErr != nil {
		ck.rep.fatal(ck.abortErr)
		ck.errors++
	}
	if p := ck.th.paused(); p > 0 {
		ck.logf("paused for %s in total (--max-lag, --max-load, --pause-file)", p.Round(time.Millisecond))
	}
	code := 0
	switch {
	case ck.errors > 0 || ctx.Err() != nil:
		code = 2
	case ck.diffs > 0:
		code = 1
	}
	ck.rep.summary(summaryOut{Tables: len(tables), Differences: ck.diffs, Warnings: ck.warnings, Errors: ck.errors,
		SyncPoints: int(ck.syncCount.Load()), PausedMS: ck.th.paused().Milliseconds(), ExitCode: code})
	return code
}

type result struct {
	chunks   int
	rows     int64
	stall    time.Duration
	start    time.Time
	elapsed  time.Duration
	syncs    int
	exact    bool // every sync point used for this table was exact
	suspects []*suspect
	sizer    *checksum.Sizer
}

// suspect is a chunk that did not match on one replica. With a non-exact
// sync point it may be an artifact and is re-checked before being reported.
type suspect struct {
	chunk    checksum.Chunk
	replica  int
	src, rep checksum.Sum
	rows     []checksum.RowDiff // nil when not drilled down
	seen     int                // sync points at which it mismatched

	// --fix-dir: statements built at the last sync point that saw the rows
	fix        []string
	fixGTID    string
	fixSkipped int
}

const tableAttempts = 3

// finish reports a checked table and records it (counters, fix SQL, state).
func (ck *checker) finish(out *tableOut) {
	parts := ck.fixParts(out)
	ck.mu.Lock()
	switch out.status() {
	case "error":
		ck.errors++
	case "diff", "schema_diff":
		ck.diffs++
	}
	if !out.skipped {
		ck.rep.table(out)
	}
	ck.addFix(parts)
	ck.mu.Unlock()
	ck.tableDone(out.name, out, parts)
}

// table checks one table with slot sl (and, for a big table at the end of
// the run, the idle slots).
func (ck *checker) table(ctx context.Context, sl *slot, schema, name string) *tableOut {
	full := schema + "." + name
	out := &tableOut{name: full, reps: ck.reps}
	t, err := checksum.LoadTable(ctx, ck.src.DB, schema, name)
	if err != nil {
		out.err = err
		return out
	}
	out.t = t
	if !strings.EqualFold(t.Engine, "InnoDB") {
		ck.tableWarn(out, "%s: engine %s has no consistent snapshots, skipped", full, t.Engine)
		out.skipped = true
		return out
	}
	// Schema must match everywhere, otherwise hashes are meaningless.
	for _, r := range ck.reps {
		rt, err := checksum.LoadTable(ctx, r.DB, schema, name)
		switch {
		case errors.Is(err, checksum.ErrNotFound):
			out.schema = append(out.schema, schemaDiff{r.Addr, "missing"})
		case err != nil:
			out.err, out.errReplica = err, r.Addr
			return out
		case rt.Signature() != t.Signature():
			out.schema = append(out.schema, schemaDiff{r.Addr, "differs"})
		}
	}
	if len(out.schema) > 0 {
		return out
	}
	if t.Key == nil {
		ck.tableWarn(out, "%s: no PRIMARY/UNIQUE NOT NULL key, checksummed as one chunk without drill-down", full)
	}

	var res *result
	for attempt := 1; ; attempt++ {
		res = &result{start: time.Now(), exact: true,
			sizer: checksum.NewSizer(ck.cfg.chunkSize, ck.cfg.chunkSizeMax, ck.cfg.chunkTime)}
		out.res = res
		lo, done, resumed := ck.restore(t, res)
		if resumed {
			ck.logf("%s: resumed after chunk %d from %s (%d suspect chunk(s) so far)", full, res.chunks, t.BoundString(lo), len(res.suspects))
		}
		if !done {
			tr := newTableRun(t, res, lo)
			tr.main = sl
			err = ck.checkChunks(ctx, tr)
		}
		if err == nil && ctx.Err() == nil && len(res.suspects) > 0 && !res.exact {
			err = ck.confirm(ctx, sl, t, res)
		}
		// 1412: the table was created or rebuilt after the sync point's
		// snapshots were opened. 1205: a pending DDL made a metadata lock wait
		// time out (--lock-wait-timeout). Start the table over with a new sync
		// point, after releasing the kept one (it may be what the DDL waits for).
		var me *mysql.MySQLError
		if attempt < tableAttempts && ctx.Err() == nil && errors.As(err, &me) && (me.Number == 1412 || me.Number == 1205) {
			ck.logf("%s: %v, checking it again with a new sync point (attempt %d)", full, err, attempt+1)
			ck.drop(sl)
			select {
			case <-ctx.Done():
			case <-time.After(time.Duration(attempt) * time.Second):
			}
			continue
		}
		break
	}
	res.elapsed = time.Since(res.start)
	if err == nil {
		err = ctx.Err()
	}
	out.err = err
	return out
}

// confirm re-checks suspects at new, independent sync points. Real drift is
// persistent; a transaction caught in flight at a non-exact sync point is not.
// When rows were drilled down, only rows that differ every time are kept.
func (ck *checker) confirm(ctx context.Context, sl *slot, t *checksum.Table, res *result) error {
	// The kept sync point's transaction holds metadata locks on every table it
	// read, on the source and the replicas: a pending DDL on one of them
	// would make the new sync points wait for it (and a replicated DDL would
	// keep the replicas from catching up). Release it first.
	ck.drop(sl)
	for round := 1; round <= ck.cfg.confirm && len(res.suspects) > 0; round++ {
		if err := ck.th.wait(ctx); err != nil {
			return err
		}
		// new, independent sync points: never the shared one, which may be the
		// one that found the suspects
		snap, err := ck.takeSnapshot(ctx, t, nil)
		if err != nil {
			return err
		}
		ck.account(res, snap, true)
		var keep []*suspect
		for _, s := range res.suspects {
			a, err := t.Checksum(ctx, snap.Conns[0], s.chunk, ck.cfg.ck)
			if err != nil {
				snap.Close()
				return err
			}
			b, err := t.Checksum(ctx, snap.Conns[s.replica+1], s.chunk, ck.cfg.ck)
			if err != nil {
				snap.Close()
				return err
			}
			if a == b {
				ck.logf("%s chunk %d on %s: mismatch not confirmed (in-flight transaction), cleared", t.FullName(), s.chunk.N, ck.reps[s.replica])
				continue
			}
			s.src, s.rep = a, b
			s.seen++
			if s.rows != nil {
				now, err := ck.rowDiff(ctx, t, s.chunk, snap, s.replica)
				if err != nil {
					snap.Close()
					return err
				}
				s.rows = intersect(s.rows, now)
				if len(s.rows) == 0 {
					ck.logf("%s chunk %d on %s: differing rows changed between checks, cleared", t.FullName(), s.chunk.N, ck.reps[s.replica])
					continue
				}
				if err := ck.fixFor(ctx, t, snap, s); err != nil {
					snap.Close()
					return err
				}
			}
			keep = append(keep, s)
		}
		ck.keep(sl, snap) // fresh: the next tables can use it
		res.suspects = keep
		if snap.Exact {
			break // an exact sync point is authoritative
		}
	}
	return nil
}

func intersect(before, now []checksum.RowDiff) []checksum.RowDiff {
	seen := map[string]bool{}
	for _, d := range before {
		seen[d.Key] = true
	}
	var out []checksum.RowDiff
	for _, d := range now {
		if seen[d.Key] {
			out = append(out, d)
		}
	}
	return out
}

// account records that res used snap. The applier stall belongs to the
// table that took the sync point (fresh), not to the ones reusing it.
func (ck *checker) account(res *result, snap *snapshot.Snapshot, fresh bool) {
	res.syncs++
	res.exact = res.exact && snap.Exact
	if !fresh {
		return
	}
	for _, s := range snap.Stall {
		res.stall = max(res.stall, s)
	}
}

// rowDiff compares the chunk row by row between source and replica r.
func (ck *checker) rowDiff(ctx context.Context, t *checksum.Table, c checksum.Chunk, snap *snapshot.Snapshot, r int) ([]checksum.RowDiff, error) {
	if !ck.cfg.drilldown || t.Key == nil {
		return nil, nil
	}
	src, err := t.RowHashes(ctx, snap.Conns[0], c, ck.cfg.ck)
	if err != nil {
		return nil, err
	}
	rep, err := t.RowHashes(ctx, snap.Conns[r+1], c, ck.cfg.ck)
	if err != nil {
		return nil, err
	}
	return checksum.Diff(src, rep), nil
}

// takeSnapshot takes a sync point. skip, when given, is checked once this
// caller's turn has come: if it returns true, no sync point is taken and
// takeSnapshot returns nil, nil.
func (ck *checker) takeSnapshot(ctx context.Context, t *checksum.Table, skip func() bool) (*snapshot.Snapshot, error) {
	var err error
	for attempt := 1; attempt <= ck.cfg.retries; attempt++ {
		var s *snapshot.Snapshot
		ck.syncMu.Lock()
		if skip != nil && skip() {
			ck.syncMu.Unlock()
			return nil, nil
		}
		t0 := time.Now()
		if merr := ck.guard.mark(ck.src.Addr, ck.reps); merr != nil {
			ck.syncMu.Unlock()
			return nil, fmt.Errorf("sync point marker: %w", merr)
		}
		s, err = snapshot.Take(ctx, ck.src, ck.reps, t.Schema, t.Name, ck.cfg.snap)
		// keep the marker only when replicas may still be stopped
		if err == nil || !errors.Is(err, snapshot.ErrNotRestarted) {
			if uerr := ck.guard.unmark(); uerr != nil && err == nil {
				err = fmt.Errorf("sync point marker: %w", uerr)
			}
		}
		if d := int64(time.Since(t0)); err == nil && d > ck.syncCost.Load() {
			ck.syncCost.Store(d) // the most expensive one seen (written under syncMu)
		}
		if err == nil {
			ck.syncCount.Add(1)
		}
		ck.syncMu.Unlock()
		if err == nil {
			return s, nil
		}
		var me *mysql.MySQLError
		retryable := errors.As(err, &me) && me.Number == 1205 || errors.Is(err, snapshot.ErrLag)
		if !retryable || ctx.Err() != nil {
			return nil, err
		}
		ck.logf("%s: snapshot attempt %d failed: %v", t.FullName(), attempt, err)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Duration(attempt) * time.Second):
		}
	}
	return nil, err
}

func engineNote(n *node.Node) string {
	if n.EngineBinlog {
		return " (binlog in InnoDB)"
	}
	return ""
}
