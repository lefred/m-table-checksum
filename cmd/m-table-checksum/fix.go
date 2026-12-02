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

package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"m-table-checksum/internal/checksum"
	"m-table-checksum/internal/snapshot"
)

// fixFile accumulates the fix SQL for one replica (--fix-dir).
type fixFile struct {
	body       strings.Builder
	statements int
	unfixable  int // differences that got a comment instead of SQL
}

// fixFor builds the fix statements of a suspect inside the sync point that
// just found its differing rows, so literals are the source values at G and
// the guards use the replica hashes at G.
func (ck *checker) fixFor(ctx context.Context, t *checksum.Table, snap *snapshot.Snapshot, s *suspect) error {
	if ck.cfg.fixDir == "" || s.rows == nil {
		return nil
	}
	stmts, skipped, err := t.FixRows(ctx, snap.Conns[0], snap.Conns[s.replica+1], s.rows, ck.cfg.ck)
	if err != nil {
		return fmt.Errorf("%s: fix SQL: %w", t.FullName(), err)
	}
	s.fix, s.fixSkipped, s.fixGTID = stmts, skipped, strings.ReplaceAll(snap.GTID, "\n", "")
	return nil
}

// fixPart is one table's contribution to one replica's fix file.
type fixPart struct {
	Body       string `json:"body"`
	Statements int    `json:"statements"`
	Unfixable  int    `json:"unfixable"`
}

// fixParts renders a checked table's fixes (or why there are none), per
// replica address.
func (ck *checker) fixParts(o *tableOut) map[string]*fixPart {
	if ck.cfg.fixDir == "" || o == nil {
		return nil
	}
	parts := map[string]*fixPart{}
	part := func(addr string) *fixPart {
		if parts[addr] == nil {
			parts[addr] = &fixPart{}
		}
		return parts[addr]
	}
	for _, d := range o.schema {
		f := part(d.Replica)
		f.Unfixable++
		f.Body += fmt.Sprintf("\n-- %s: schema %s on this replica, no row fix generated (fix the schema first)\n", o.name, d.Problem)
	}
	if o.res == nil || o.t == nil {
		return parts
	}
	for _, s := range o.res.suspects {
		f := part(ck.reps[s.replica].Addr)
		where := fmt.Sprintf("%s chunk %d %s..%s", o.name, s.chunk.N, o.t.BoundString(s.chunk.Lo), o.t.BoundString(s.chunk.Hi))
		if s.rows == nil {
			f.Unfixable++
			f.Body += fmt.Sprintf("\n-- %s: rows %d vs %d, no row-level drill-down (no usable PRIMARY/UNIQUE NOT NULL key), no fix generated\n",
				where, s.src.Count, s.rep.Count)
			continue
		}
		var b strings.Builder
		fmt.Fprintf(&b, "\n-- %s: %d row(s), values at sync point GTID %s\n", where, len(s.rows), s.fixGTID)
		if s.fixSkipped > 0 {
			f.Unfixable += s.fixSkipped
			fmt.Fprintf(&b, "-- %d row(s) skipped (nothing to write, or the row could not be read back)\n", s.fixSkipped)
		}
		for _, st := range s.fix {
			b.WriteString(st)
			b.WriteByte('\n')
		}
		f.Body += b.String()
		f.Statements += len(s.fix)
	}
	return parts
}

// addFix appends a table's parts to the replicas' files.
func (ck *checker) addFix(parts map[string]*fixPart) {
	if ck.cfg.fixDir == "" {
		return
	}
	if ck.fixes == nil {
		ck.fixes = make([]fixFile, len(ck.reps))
	}
	for i, r := range ck.reps {
		if p := parts[r.Addr]; p != nil {
			f := &ck.fixes[i]
			f.body.WriteString(p.Body)
			f.statements += p.Statements
			f.unfixable += p.Unfixable
		}
	}
}

const fixHeader = `-- m-table-checksum fix SQL for replica %s (source %s)
-- generated %s: %d statement(s), %d difference(s) without a fix
--
-- Run it on THIS replica only, soon after the check, for example:
--   mysql -h <replica> -u <admin> < %s
-- It needs privileges to set sql_log_bin, and read_only / super_read_only off.
-- Nothing is written to the binlog: every replica gets its own file, and
-- replicas downstream of this one are fixed by their own files.
--
-- Every statement sets a row to the source's values at the sync point (GTID
-- in the comment above it), and only if the replica row is still in the state
-- seen then: absent for an INSERT, same MD5 for an UPDATE or a DELETE. A
-- statement with 0 rows affected means the row changed since: run the check
-- again.
SET SESSION sql_log_bin = 0;
SET SESSION time_zone = '+00:00';
SET NAMES utf8mb4;
`

// writeFixes writes one file per replica, also when it has no difference,
// so that a stale file from an earlier run is never applied by mistake.
func (ck *checker) writeFixes() error {
	if ck.cfg.fixDir == "" {
		return nil
	}
	if ck.fixes == nil {
		ck.fixes = make([]fixFile, len(ck.reps))
	}
	repl := strings.NewReplacer(":", "_", "/", "_", "\\", "_")
	for i, r := range ck.reps {
		f := &ck.fixes[i]
		path := filepath.Join(ck.cfg.fixDir, repl.Replace(r.Addr)+".sql")
		var b strings.Builder
		fmt.Fprintf(&b, fixHeader, r.Addr, ck.src.Addr, time.Now().UTC().Format(time.RFC3339),
			f.statements, f.unfixable, filepath.Base(path))
		if f.body.Len() == 0 {
			b.WriteString("\n-- no differences\n")
		} else {
			b.WriteString(f.body.String())
		}
		if err := os.WriteFile(path, []byte(b.String()), 0o600); err != nil {
			return err
		}
		ck.rep.fix(r.Addr, path, f.statements)
	}
	return nil
}
