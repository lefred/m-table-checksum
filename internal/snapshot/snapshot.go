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

// Package snapshot opens InnoDB consistent-snapshot transactions on the
// source and on every replica, all positioned at the same GTID set, so that
// one table can be read "at the same logical time" everywhere while
// replication keeps running.
//
// Protocol (per table, or per segment of a large table):
//
//	0 replicas: wait, replication still running, until they have the source's
//	            current position (WAIT_FOR_EXECUTED_GTID_SET / MASTER_GTID_WAIT),
//	            so that the stopped window in steps 1-3 is only milliseconds
//	1 replicas: STOP REPLICA SQL_THREAD          -> applied set R ⊆ source set
//	            (MariaDB: STOP SLAVE, UNTIL master_gtid_pos needs both threads stopped)
//	2 source:   MariaDB  snapshot; G := BINLOG_GTID_POS(binlog_snapshot_file/_position)  exact
//	            Percona  snapshot; G := Binlog_snapshot_gtid_executed                     exact
//	            MySQL --source-lock: LOCK TABLES t READ; snapshot (other conn);
//	                     G := @@gtid_executed; UNLOCK TABLES                           exact
//	            MySQL    snapshot + G := @@gtid_executed in one round trip         NOT exact
//	3 replicas: START REPLICA SQL_THREAD UNTIL G; wait; snapshot; START REPLICA
//
// Stopping the replicas before reading G avoids the race where a fast replica
// applies transactions past G before UNTIL is set.
//
// Default MySQL mode is not exact because MySQL commits in the engines before
// it adds the commit group's GTIDs to gtid_executed (see
// MYSQL_BIN_LOG::process_commit_stage_queue): a few in-flight transactions may
// be visible on one side only. Callers must confirm mismatches at another,
// independent sync point. LOCK TABLES is exact but waits behind any long
// transaction on the table, and while it waits it blocks new writers to it.
package snapshot

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"m-table-checksum/internal/node"
)

type Options struct {
	SourceLock      bool          // MySQL source: use LOCK TABLES t READ for an exact sync point
	LockWaitTimeout time.Duration // MySQL source: max wait for LOCK TABLES ... READ
	SyncTimeout     time.Duration // max wait for a replica to reach G
}

// ErrLag means a replica could not catch up with the source in time.
var ErrLag = errors.New("replica lagging")

// Snapshot holds one open read-only transaction per node, all at GTID.
type Snapshot struct {
	GTID  string
	Conns []*sql.Conn // [0] = source, [i] = replicas[i-1]
	Stall []time.Duration
	Taken time.Time
	Exact bool // false: mismatches may be sync artifacts and must be confirmed
	Notes []string

	repExact []bool
}

// Close ends every snapshot transaction. It ignores the caller's context
// on purpose so that it still runs after a SIGINT.
func (s *Snapshot) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for i, c := range s.Conns {
		if c != nil {
			c.ExecContext(ctx, "COMMIT")
			c.Close()
			s.Conns[i] = nil
		}
	}
}

// Take runs the synchronisation protocol for table schema.table.
func Take(ctx context.Context, src *node.Node, reps []*node.Node, schema, table string, opt Options) (_ *Snapshot, err error) {
	s := &Snapshot{Conns: make([]*sql.Conn, len(reps)+1), Stall: make([]time.Duration, len(reps)), repExact: make([]bool, len(reps))}
	ctl := make([]*sql.Conn, len(reps))

	var mu sync.Mutex
	stopped := map[int]time.Time{}

	defer func() {
		// Whatever happened (error, SIGINT...), never leave a replica stopped.
		rctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		mu.Lock()
		for i := range stopped {
			if e := Restart(rctx, reps[i]); e != nil {
				err = errors.Join(err, fmt.Errorf("%w on %s: %w", ErrNotRestarted, reps[i], e))
			}
		}
		mu.Unlock()
		for _, c := range ctl {
			if c != nil {
				c.Close()
			}
		}
		if err != nil {
			s.Close()
		}
	}()

	// 0. catch up with replication running
	if err = catchUp(ctx, src, reps, opt.SyncTimeout); err != nil {
		return nil, err
	}

	// 1. freeze the appliers
	for i, r := range reps {
		if ctl[i], err = r.Conn(ctx); err != nil {
			return nil, err
		}
		st, err := r.ReplicaStatus(ctx, ctl[i])
		if err != nil {
			return nil, err
		}
		if st == nil {
			return nil, fmt.Errorf("%s is not a replica", r)
		}
		if node.SQLRunning(st) != "Yes" {
			return nil, fmt.Errorf("%s: replication applier is not running (%s)", r, node.Pick(st, "Last_SQL_Error"))
		}
		// MariaDB only accepts UNTIL master_gtid_pos with both threads stopped.
		stop := "STOP " + r.ReplicaKW() + " SQL_THREAD"
		if r.Flavor == node.MariaDB {
			stop = "STOP SLAVE"
		}
		if _, err := ctl[i].ExecContext(ctx, stop); err != nil {
			return nil, fmt.Errorf("%s: %w", r, err)
		}
		mu.Lock()
		stopped[i] = time.Now()
		mu.Unlock()
	}

	// 2. snapshot the source and get G
	if s.Conns[0], err = src.Conn(ctx); err != nil {
		return nil, err
	}
	switch {
	case src.Flavor == node.MariaDB:
		s.GTID, err = sourceMariaDB(ctx, src, s.Conns[0])
		s.Exact = true
	case opt.SourceLock:
		s.GTID, err = sourceMySQLLock(ctx, src, s.Conns[0], schema, table, opt)
		s.Exact = true
	default:
		s.GTID, s.Exact, err = sourceMySQL(ctx, src, s.Conns[0])
	}
	if err != nil {
		return nil, err
	}
	s.Taken = time.Now()

	// 3. bring every replica exactly to G and snapshot it
	errs := make([]error, len(reps))
	var wg sync.WaitGroup
	for i, r := range reps {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = syncReplica(ctx, r, ctl[i], s, i, opt, &mu)
			if errs[i] != nil {
				return
			}
			rerr := Restart(ctx, r)
			mu.Lock()
			s.Stall[i] = time.Since(stopped[i])
			if rerr == nil {
				delete(stopped, i)
			}
			mu.Unlock()
			errs[i] = rerr
		}()
	}
	wg.Wait()
	if err = errors.Join(errs...); err != nil {
		return nil, err
	}
	for _, e := range s.repExact {
		s.Exact = s.Exact && e
	}
	return s, nil
}

// sourceMySQL opens the snapshot and reads gtid_executed in a single round
// trip (multi-statement). On Percona Server the snapshot's exact GTID set is
// exposed as Binlog_snapshot_gtid_executed and used instead.
// catchUp waits until every replica has applied the source's current GTID
// set, without stopping anything.
func catchUp(ctx context.Context, src *node.Node, reps []*node.Node, timeout time.Duration) error {
	var g, wait string
	if src.Flavor == node.MySQL {
		if err := src.DB.QueryRowContext(ctx, "SELECT @@GLOBAL.gtid_executed").Scan(&g); err != nil {
			return err
		}
		g = strings.ReplaceAll(g, "\n", "")
		wait = "SELECT WAIT_FOR_EXECUTED_GTID_SET(?, ?)" // 0 = ok, 1 = timeout
	} else {
		if err := src.DB.QueryRowContext(ctx, "SELECT @@GLOBAL.gtid_binlog_pos").Scan(&g); err != nil {
			return err
		}
		wait = "SELECT MASTER_GTID_WAIT(?, ?)" // 0 = ok, -1 = timeout
	}
	secs := max(1, int(timeout.Seconds()))
	errs := make([]error, len(reps))
	var wg sync.WaitGroup
	for i, r := range reps {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var rc int
			if err := r.DB.QueryRowContext(ctx, wait, g, secs).Scan(&rc); err != nil {
				errs[i] = fmt.Errorf("%s: %w", r, err)
			} else if rc != 0 {
				errs[i] = fmt.Errorf("%s: still behind the source after %s: %w", r, timeout, ErrLag)
			}
		}()
	}
	wg.Wait()
	return errors.Join(errs...)
}

func sourceMySQL(ctx context.Context, src *node.Node, snap *sql.Conn) (string, bool, error) {
	rows, err := snap.QueryContext(ctx, "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY; SELECT @@GLOBAL.gtid_executed")
	if err != nil {
		return "", false, fmt.Errorf("%s: %w", src, err)
	}
	var g string
	found := false
	for !found {
		if rows.Next() {
			found = true
			err = rows.Scan(&g)
			break
		}
		if !rows.NextResultSet() {
			break
		}
	}
	if e := rows.Close(); err == nil {
		err = e
	}
	if err == nil && !found {
		err = fmt.Errorf("%s: could not read gtid_executed", src)
	}
	if err != nil {
		return "", false, err
	}
	st, err := node.RowMaps(ctx, snap, "SHOW SESSION STATUS LIKE 'Binlog_snapshot_gtid_executed'")
	if err != nil {
		return "", false, err
	}
	if len(st) == 1 && st[0]["Value"] != "" {
		return strings.ReplaceAll(st[0]["Value"], "\n", ""), true, nil
	}
	return strings.ReplaceAll(g, "\n", ""), false, nil
}

func sourceMySQLLock(ctx context.Context, src *node.Node, snap *sql.Conn, schema, table string, opt Options) (string, error) {
	lock, err := src.Conn(ctx)
	if err != nil {
		return "", err
	}
	defer lock.Close()
	secs := int(opt.LockWaitTimeout.Seconds())
	if secs < 1 {
		secs = 1
	}
	if _, err := lock.ExecContext(ctx, "SET SESSION lock_wait_timeout = ?", secs); err != nil {
		return "", err
	}
	// While t is read-locked no transaction touching t can commit, so the
	// snapshot content of t is exactly "t after gtid_executed".
	if _, err := lock.ExecContext(ctx, fmt.Sprintf("LOCK TABLES %s.%s READ", qi(schema), qi(table))); err != nil {
		return "", fmt.Errorf("%s: LOCK TABLES: %w", src, err)
	}
	defer lock.ExecContext(context.Background(), "UNLOCK TABLES")
	if _, err := snap.ExecContext(ctx, "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY"); err != nil {
		return "", fmt.Errorf("%s: %w", src, err)
	}
	var g string
	if err := lock.QueryRowContext(ctx, "SELECT @@GLOBAL.gtid_executed").Scan(&g); err != nil {
		return "", err
	}
	return strings.ReplaceAll(g, "\n", ""), nil
}

func syncReplica(ctx context.Context, r *node.Node, ctl *sql.Conn, s *Snapshot, i int, opt Options, mu *sync.Mutex) error {
	var until string
	if r.Flavor == node.MySQL {
		until = "START " + r.ReplicaKW() + " SQL_THREAD UNTIL SQL_AFTER_GTIDS = ?"
	} else {
		until = "START SLAVE UNTIL master_gtid_pos = ?"
	}
	if _, err := ctl.ExecContext(ctx, until, s.GTID); err != nil {
		return fmt.Errorf("%s: %w", r, err)
	}
	deadline := time.Now().Add(opt.SyncTimeout)
	for {
		st, err := r.ReplicaStatus(ctx, ctl)
		if err != nil {
			return err
		}
		if node.SQLRunning(st) != "Yes" {
			if e := node.Pick(st, "Last_SQL_Errno"); e != "" && e != "0" {
				return fmt.Errorf("%s: applier stopped with error %s: %s", r, e, node.Pick(st, "Last_SQL_Error"))
			}
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s: did not reach source GTID within %s: %w", r, opt.SyncTimeout, ErrLag)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
	if r.Flavor == node.MySQL {
		ok, err := reachedMySQL(ctx, ctl, s.GTID)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("%s: applier stopped before reaching %s", r, s.GTID)
		}
		s.repExact[i] = true
	} else {
		exact, at, err := mariaExact(ctx, ctl, s.GTID)
		if err != nil {
			return err
		}
		s.repExact[i] = exact
		if !exact {
			mu.Lock()
			s.Notes = append(s.Notes, fmt.Sprintf("%s stopped at %s, not exactly at %s", r, at, s.GTID))
			mu.Unlock()
		}
	}
	c, err := r.Conn(ctx)
	if err != nil {
		return err
	}
	s.Conns[i+1] = c
	if _, err := c.ExecContext(ctx, "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY"); err != nil {
		return fmt.Errorf("%s: %w", r, err)
	}
	return nil
}

func reachedMySQL(ctx context.Context, q node.Querier, g string) (bool, error) {
	var ok int
	err := q.QueryRowContext(ctx, "SELECT GTID_SUBSET(?, @@GLOBAL.gtid_executed)", g).Scan(&ok)
	return ok == 1, err
}

// restart clears any UNTIL condition and resumes both replication threads.
// ErrNotRestarted: a replica stopped by Take could not be restarted.
var ErrNotRestarted = errors.New("CRITICAL: could not restart replication")

// Restart starts replication on r again, receiver and applier, without any
// UNTIL condition.
func Restart(ctx context.Context, r *node.Node) error {
	kw := r.ReplicaKW()
	if _, err := r.DB.ExecContext(ctx, "STOP "+kw+" SQL_THREAD"); err != nil {
		return err
	}
	_, err := r.DB.ExecContext(ctx, "START "+kw)
	return err
}

func qi(s string) string { return "`" + strings.ReplaceAll(s, "`", "``") + "`" }
