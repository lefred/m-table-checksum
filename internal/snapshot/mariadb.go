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

package snapshot

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"m-table-checksum/internal/node"
)

// MariaDB GTID positions: one d-s-n per replication domain.

type mgtid struct {
	server, seq uint64
}

type mpos map[uint64]mgtid // domain -> gtid

func parseMariaPos(s string) mpos {
	m := mpos{}
	for _, g := range strings.Split(s, ",") {
		p := strings.Split(strings.TrimSpace(g), "-")
		if len(p) != 3 {
			continue
		}
		d, e1 := strconv.ParseUint(p[0], 10, 32)
		sv, e2 := strconv.ParseUint(p[1], 10, 32)
		n, e3 := strconv.ParseUint(p[2], 10, 64)
		if e1 == nil && e2 == nil && e3 == nil {
			m[d] = mgtid{sv, n}
		}
	}
	return m
}

func (m mpos) String() string {
	ds := make([]uint64, 0, len(m))
	for d := range m {
		ds = append(ds, d)
	}
	sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
	parts := make([]string, len(ds))
	for i, d := range ds {
		parts[i] = fmt.Sprintf("%d-%d-%d", d, m[d].server, m[d].seq)
	}
	return strings.Join(parts, ",")
}

// sourceMariaDB opens the snapshot and returns the GTID position matching it.
//
// The snapshot and Binlog_snapshot_file/_position are atomic: the group
// commit leader advances the binlog position and runs commit_ordered()
// (InnoDB visibility) under LOCK_commit_ordered, and
// ha_start_consistent_snapshot() takes the same mutex.
func sourceMariaDB(ctx context.Context, src *node.Node, snap *sql.Conn) (string, error) {
	if _, err := snap.ExecContext(ctx, "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY"); err != nil {
		return "", fmt.Errorf("%s: %w", src, err)
	}
	rows, err := node.RowMaps(ctx, snap, "SHOW SESSION STATUS LIKE 'binlog_snapshot_%'")
	if err != nil {
		return "", err
	}
	var file, pos string
	for _, r := range rows {
		switch r["Variable_name"] {
		case "Binlog_snapshot_file":
			file = r["Value"]
		case "Binlog_snapshot_position":
			pos = r["Value"]
		}
	}
	if file == "" {
		return "", fmt.Errorf("%s: no binlog_snapshot_file, is log_bin enabled?", src)
	}
	if src.EngineBinlog {
		return engineGTIDPos(ctx, src, snap, file, pos)
	}
	var g sql.NullString
	if err := snap.QueryRowContext(ctx, "SELECT BINLOG_GTID_POS(?, ?)", file, pos).Scan(&g); err != nil {
		return "", err
	}
	if !g.Valid {
		return "", fmt.Errorf("%s: BINLOG_GTID_POS(%s, %s) returned NULL", src, file, pos)
	}
	return g.String, nil
}

var gtidInfo = regexp.MustCompile(`GTID (\d+)-(\d+)-(\d+)`)

const (
	eventsPage    = 5000
	maxScanEvents = 2_000_000
)

// engineGTIDPos maps a snapshot position in a binlog stored in InnoDB
// (binlog_storage_engine=innodb, MariaDB 12.3+) to a GTID position.
// BINLOG_GTID_POS() is not available there.
//
// "SHOW BINLOG EVENTS IN f FROM p" starts at the first GTID after p, so for
// every domain the first GTID listed is the first transaction the snapshot
// does NOT contain. With F = d-s-n, the target is d-s-(n-1): the replica's
// source-side dump thread stops after d-s-(n-1), or, when that GTID does not
// exist, before d-s-n (sql_repl.cc: "seq_no > until_seq_no ... stop now and
// skip the current event group"). Domains with no event after p keep their
// current Gtid_Binlog_Pos entry, read before the scan.
func engineGTIDPos(ctx context.Context, src *node.Node, q node.Querier, file, pos string) (string, error) {
	ms, err := node.RowMaps(ctx, q, "SHOW MASTER STATUS")
	if err != nil || len(ms) != 1 {
		return "", fmt.Errorf("%s: SHOW MASTER STATUS: %v", src, err)
	}
	cur := parseMariaPos(ms[0]["Gtid_Binlog_Pos"])
	// Every GTID in cur is in a file up to this one. Later files can already
	// be listed (preallocated) but SHOW BINLOG EVENTS refuses them.
	lastFile := ms[0]["File"]

	logs, err := node.RowMaps(ctx, q, "SHOW BINARY LOGS")
	if err != nil {
		return "", err
	}
	start, end := -1, -1
	for i, l := range logs {
		if l["Log_name"] == file {
			start = i
		}
		if l["Log_name"] == lastFile {
			end = i
		}
	}
	if start < 0 || end < start {
		return "", fmt.Errorf("%s: snapshot binlog %s / current %s not in SHOW BINARY LOGS", src, file, lastFile)
	}

	first := mpos{}
	seenCur := map[uint64]bool{}
	scanned := 0
scan:
	for _, l := range logs[start : end+1] {
		from := "0"
		if l["Log_name"] == file {
			from = pos
		}
		for off := 0; ; off += eventsPage {
			ev, err := node.RowMaps(ctx, q, fmt.Sprintf("SHOW BINLOG EVENTS IN '%s' FROM %s LIMIT %d, %d",
				strings.ReplaceAll(l["Log_name"], "'", "''"), from, off, eventsPage))
			if err != nil {
				return "", fmt.Errorf("%s: %w", src, err)
			}
			for _, e := range ev {
				if e["Event_type"] != "Gtid" {
					continue
				}
				m := gtidInfo.FindStringSubmatch(e["Info"])
				if m == nil {
					continue
				}
				g := parseMariaPos(m[1] + "-" + m[2] + "-" + m[3])
				for d, x := range g {
					if _, ok := first[d]; !ok {
						first[d] = x
					}
					if c, ok := cur[d]; ok && c == x {
						seenCur[d] = true
					}
				}
				// every domain known before the scan has been located
				if len(seenCur) == len(cur) {
					break scan
				}
			}
			scanned += len(ev)
			if scanned > maxScanEvents {
				return "", fmt.Errorf("%s: scanned %d binlog events after the snapshot without catching up, write rate too high", src, scanned)
			}
			if len(ev) < eventsPage {
				break // end of this file
			}
		}
	}

	target := mpos{}
	for d, c := range cur {
		f, ok := first[d]
		switch {
		case !ok:
			target[d] = c // no event after the snapshot in this domain
		case f.seq > 1:
			target[d] = mgtid{f.server, f.seq - 1}
		default:
			// domain started after the snapshot: nothing to apply. An absent
			// domain is skipped entirely by the dump thread, which is right.
		}
	}
	if len(target) == 0 {
		return "", fmt.Errorf("%s: empty GTID position for snapshot %s:%s", src, file, pos)
	}
	return target.String(), nil
}

// mariaExact reports whether the replica stopped exactly at g in every
// domain (same seq_no). It is false after a seq_no gap, out-of-order GTIDs
// (gtid_strict_mode=OFF) or a domain whose writer changed; the sync point is
// then used as non-exact and mismatches get confirmed.
func mariaExact(ctx context.Context, q node.Querier, g string) (bool, string, error) {
	var cur string
	if err := q.QueryRowContext(ctx, "SELECT @@GLOBAL.gtid_slave_pos").Scan(&cur); err != nil {
		return false, "", err
	}
	have := parseMariaPos(cur)
	for d, want := range parseMariaPos(g) {
		if h, ok := have[d]; !ok || h.seq != want.seq {
			return false, cur, nil
		}
	}
	return true, cur, nil
}
