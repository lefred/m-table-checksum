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
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"reflect"
	"sort"
	"strconv"
	"time"

	"m-table-checksum/internal/checksum"
)

// runState is the --resume file: what a run has done so far, so that an
// interrupted run can continue where it stopped. Completed tables keep their
// rendered output and fix SQL; the table in progress keeps its next key bound
// and everything found so far. It is rewritten atomically after every batch.
type runState struct {
	Version  int                   `json:"version"`
	Key      runKey                `json:"run"`
	Started  time.Time             `json:"started"`
	Updated  time.Time             `json:"updated"`
	Finished bool                  `json:"finished"`
	Done     map[string]*doneTable `json:"-"`                 // kept in path + ".done", one JSON line per table
	Partial  map[string]*progress  `json:"partial,omitempty"` // unfinished tables' checkpoints

	path      string
	resumed   bool // loaded from an unfinished run
	saveError bool // reported once
}

const stateVersion = 2

// doneLine is a line of the append-only done log.
type doneLine struct {
	Table string     `json:"table"`
	Done  *doneTable `json:"done"`
}

// runKey identifies a run: resuming with a different one is refused, since
// the saved results would not mean the same thing.
type runKey struct {
	Source          string   `json:"source"`
	Replicas        []string `json:"replicas"`
	Databases       []string `json:"databases,omitempty"`
	IgnoreDatabases []string `json:"ignore_databases,omitempty"`
	Tables          []string `json:"tables,omitempty"`
	IgnoreTables    []string `json:"ignore_tables,omitempty"`
	FloatPrecision  int      `json:"float_precision"`
	Drilldown       bool     `json:"drilldown"`
	Fix             bool     `json:"fix"`
}

type doneTable struct {
	Status   string              `json:"status"` // as in the JSON output, or "skipped"
	Warnings []string            `json:"warnings,omitempty"`
	Text     string              `json:"text,omitempty"`
	JSON     string              `json:"json,omitempty"`
	Fix      map[string]*fixPart `json:"fix,omitempty"` // by replica address
}

type progress struct {
	Table     string          `json:"table"`
	Signature string          `json:"signature"`
	Lo        []string        `json:"lo"`   // next lower bound (EncodeBound)
	Done      bool            `json:"done"` // every chunk checked, confirmation pending
	Chunks    int             `json:"chunks"`
	Rows      int64           `json:"rows"`
	Syncs     int             `json:"sync_points"`
	Exact     bool            `json:"exact"`
	StallMS   int64           `json:"max_stall_ms"`
	ElapsedMS int64           `json:"elapsed_ms"`
	ChunkSize int             `json:"chunk_size"`
	Suspects  []*savedSuspect `json:"suspects,omitempty"`
}

type savedSuspect struct {
	Chunk      int        `json:"chunk"`
	Lo         []string   `json:"lo"`
	Hi         []string   `json:"hi"`
	Replica    string     `json:"replica"`
	Src        savedSum   `json:"source"`
	Rep        savedSum   `json:"replica_sum"`
	Seen       int        `json:"sync_points"`
	Drilled    bool       `json:"drilldown"`
	Rows       []savedRow `json:"rows,omitempty"`
	Fix        []string   `json:"fix,omitempty"`
	FixGTID    string     `json:"fix_gtid,omitempty"`
	FixSkipped int        `json:"fix_skipped,omitempty"`
}

type savedSum struct {
	Count int64  `json:"count"`
	Hash  string `json:"hash"` // hex, 64-bit safe
}

type savedRow struct {
	Kind    string   `json:"kind"`
	Key     string   `json:"key"`
	Vals    []string `json:"vals"`
	RepHash string   `json:"rep_hash,omitempty"`
}

func sortedKeys(m map[string]bool) []string {
	var s []string
	for k := range m {
		s = append(s, k)
	}
	sort.Strings(s)
	return s
}

func (ck *checker) runKey() runKey {
	k := runKey{
		Source:          ck.src.Addr,
		Databases:       sortedKeys(ck.cfg.filter.Databases),
		IgnoreDatabases: sortedKeys(ck.cfg.filter.IgnoreDatabases),
		Tables:          sortedKeys(ck.cfg.filter.Tables),
		IgnoreTables:    sortedKeys(ck.cfg.filter.IgnoreTables),
		FloatPrecision:  ck.cfg.ck.FloatPrecision,
		Drilldown:       ck.cfg.drilldown,
		Fix:             ck.cfg.fixDir != "",
	}
	for _, r := range ck.reps {
		k.Replicas = append(k.Replicas, r.Addr)
	}
	sort.Strings(k.Replicas)
	return k
}

// openState loads path to continue an unfinished run with the same key, or
// starts a new state (no file yet, or the previous run finished).
//
// The state is two files. path holds the run's identity and the checkpoints
// of unfinished tables: small, replaced atomically after every batch.
// path.done gets one JSON line per completed table (its output, warnings and
// fix SQL), appended and synced once: rewriting them after every batch would
// cost a lot on a run with much drift.
func openState(path string, key runKey) (*runState, string, error) {
	fresh := &runState{Version: stateVersion, Key: key, Started: time.Now().UTC(),
		Done: map[string]*doneTable{}, Partial: map[string]*progress{}, path: path}
	startFresh := func(note string) (*runState, string, error) {
		if err := os.Remove(path + ".done"); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, "", err
		}
		return fresh, note, nil
	}
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return startFresh("")
	}
	if err != nil {
		return nil, "", err
	}
	var st runState
	if err := json.Unmarshal(b, &st); err != nil {
		return nil, "", fmt.Errorf("%s: not a m-table-checksum state file: %w", path, err)
	}
	if st.Version != stateVersion {
		return nil, "", fmt.Errorf("%s: state version %d, this build writes %d: remove the file", path, st.Version, stateVersion)
	}
	if st.Finished {
		return startFresh(fmt.Sprintf("%s: the previous run finished at %s, starting a new one", path, st.Updated.Format(time.RFC3339)))
	}
	if !reflect.DeepEqual(st.Key, key) {
		was, _ := json.Marshal(st.Key)
		now, _ := json.Marshal(key)
		return nil, "", fmt.Errorf("%s holds an unfinished run with other settings, remove it to start over:\n  saved: %s\n  now:   %s", path, was, now)
	}
	if st.Done == nil {
		st.Done = map[string]*doneTable{}
	}
	if st.Partial == nil {
		st.Partial = map[string]*progress{}
	}
	if err := st.loadDone(path + ".done"); err != nil {
		return nil, "", err
	}
	st.path, st.resumed = path, true
	return &st, "", nil
}

// loadDone reads the done log. A torn last line (a crash while appending)
// is ignored: that table is checked again.
func (st *runState) loadDone(path string) error {
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, line := range bytes.Split(b, []byte("\n")) {
		var d doneLine
		if len(bytes.TrimSpace(line)) == 0 || json.Unmarshal(line, &d) != nil || d.Done == nil {
			continue
		}
		st.Done[d.Table] = d.Done
		delete(st.Partial, d.Table)
	}
	return nil
}

// appendDone records a completed table in the done log, synced to disk.
func (st *runState) appendDone(name string, d *doneTable) error {
	b, err := json.Marshal(doneLine{name, d})
	if err != nil {
		return err
	}
	f, err := os.OpenFile(st.path+".done", os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		return err
	}
	if _, err = f.Write(append(b, '\n')); err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

// save writes the state atomically: a crash leaves the previous version.
func (st *runState) save() error {
	if st == nil {
		return nil
	}
	st.Updated = time.Now().UTC()
	b, err := json.Marshal(st)
	if err != nil {
		return err
	}
	tmp := st.path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, st.path)
}

// saveState writes the state file. Tables are checked concurrently, so the
// state and its file are only touched under stMu; the warning about a failed
// write is reported after releasing it.
func (ck *checker) saveState() {
	if ck.state == nil {
		return
	}
	ck.stMu.Lock()
	err := ck.state.save()
	first := err != nil && !ck.state.saveError
	if first {
		ck.state.saveError = true
	}
	ck.stMu.Unlock()
	if first {
		ck.warnf("cannot write the resume state %s: %v (this run will not be resumable)", ck.state.path, err)
	}
}

func (ck *checker) doneTable(table string) *doneTable {
	if ck.state == nil {
		return nil
	}
	ck.stMu.Lock()
	defer ck.stMu.Unlock()
	return ck.state.Done[table]
}

// tableDone records a completed table. Tables that ended in error are not
// recorded: a resumed run checks them again, from their last checkpoint.
func (ck *checker) tableDone(name string, out *tableOut, parts map[string]*fixPart) {
	st := ck.state
	if st == nil {
		return
	}
	d := &doneTable{Status: out.status(), Warnings: out.warnings, Fix: parts}
	switch d.Status {
	case "error":
		return
	case "skipped":
	default:
		var tb, jb bytes.Buffer
		(&textReporter{w: &tb, maxRows: ck.cfg.maxDiffRows}).table(out)
		jr, _ := newReporter("json", &jb, ck.cfg.maxDiffRows)
		jr.table(out)
		d.Text, d.JSON = tb.String(), jb.String()
	}
	ck.stMu.Lock()
	err := st.appendDone(name, d)
	if err == nil {
		st.Done[name] = d
		delete(st.Partial, name)
	}
	ck.stMu.Unlock()
	if err != nil {
		ck.warnf("cannot append to the resume log %s.done: %v (this table will be checked again on resume)", st.path, err)
		return
	}
	ck.saveState()
}

// replay reports a table completed by an earlier part of the run.
func (ck *checker) replay(d *doneTable) {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	for _, w := range d.Warnings {
		ck.warnings++
		ck.rep.warn("", w)
	}
	ck.rep.replay(d.Text, d.JSON)
	switch d.Status {
	case "diff", "schema_diff":
		ck.diffs++
	}
	ck.addFix(d.Fix)
}

// checkpoint records the progress of the table being checked: every chunk
// before lo has been compared (done: all of them).
func (ck *checker) checkpoint(t *checksum.Table, lo checksum.Bound, res *result, done bool) {
	st := ck.state
	if st == nil {
		return
	}
	p := &progress{
		Table: t.FullName(), Signature: t.Signature(), Lo: t.EncodeBound(lo), Done: done,
		Chunks: res.chunks, Rows: res.rows, Syncs: res.syncs, Exact: res.exact,
		StallMS: res.stall.Milliseconds(), ElapsedMS: time.Since(res.start).Milliseconds(),
		ChunkSize: res.sizer.Size(),
	}
	for _, s := range res.suspects {
		ss := &savedSuspect{
			Chunk: s.chunk.N, Lo: t.EncodeBound(s.chunk.Lo), Hi: t.EncodeBound(s.chunk.Hi),
			Replica: ck.reps[s.replica].Addr, Seen: s.seen, Drilled: s.rows != nil,
			Src: savedSum{s.src.Count, strconv.FormatUint(s.src.Hash, 16)},
			Rep: savedSum{s.rep.Count, strconv.FormatUint(s.rep.Hash, 16)},
			Fix: s.fix, FixGTID: s.fixGTID, FixSkipped: s.fixSkipped,
		}
		for _, r := range s.rows {
			ss.Rows = append(ss.Rows, savedRow{r.Kind, r.Key, t.EncodeBound(r.Vals), r.RepHash})
		}
		p.Suspects = append(p.Suspects, ss)
	}
	ck.stMu.Lock()
	st.Partial[p.Table] = p
	ck.stMu.Unlock()
	ck.saveState()
}

// restore continues a table from its checkpoint. It returns false (start the
// table over) when there is none, or when the table changed since.
func (ck *checker) restore(t *checksum.Table, res *result) (lo checksum.Bound, done, ok bool) {
	st := ck.state
	if st == nil {
		return nil, false, false
	}
	ck.stMu.Lock()
	p := st.Partial[t.FullName()]
	ck.stMu.Unlock()
	if p == nil {
		return nil, false, false
	}
	if p.Signature != t.Signature() {
		ck.logf("%s: schema changed since the checkpoint, checking it from the start", t.FullName())
		return nil, false, false
	}
	idx := map[string]int{}
	for i, r := range ck.reps {
		idx[r.Addr] = i
	}
	var suspects []*suspect
	for _, ss := range p.Suspects {
		s, err := ck.restoreSuspect(t, ss, idx)
		if err != nil {
			ck.logf("%s: unreadable checkpoint (%v), checking it from the start", t.FullName(), err)
			return nil, false, false
		}
		suspects = append(suspects, s)
	}
	lo, err := t.DecodeBound(p.Lo)
	if err != nil {
		ck.logf("%s: unreadable checkpoint (%v), checking it from the start", t.FullName(), err)
		return nil, false, false
	}
	res.chunks, res.rows, res.syncs, res.exact = p.Chunks, p.Rows, p.Syncs, p.Exact
	res.stall = time.Duration(p.StallMS) * time.Millisecond
	res.start = time.Now().Add(-time.Duration(p.ElapsedMS) * time.Millisecond)
	res.suspects = suspects
	if p.ChunkSize > 0 {
		res.sizer = checksum.NewSizer(p.ChunkSize, max(ck.cfg.chunkSizeMax, p.ChunkSize), ck.cfg.chunkTime)
	}
	return lo, p.Done, true
}

func (ck *checker) restoreSuspect(t *checksum.Table, ss *savedSuspect, idx map[string]int) (*suspect, error) {
	r, ok := idx[ss.Replica]
	if !ok {
		return nil, fmt.Errorf("unknown replica %s", ss.Replica)
	}
	s := &suspect{replica: r, seen: ss.Seen, fix: ss.Fix, fixGTID: ss.FixGTID, fixSkipped: ss.FixSkipped}
	var err error
	s.chunk.N = ss.Chunk
	if s.chunk.Lo, err = t.DecodeBound(ss.Lo); err != nil {
		return nil, err
	}
	if s.chunk.Hi, err = t.DecodeBound(ss.Hi); err != nil {
		return nil, err
	}
	if s.src, err = ss.Src.sum(); err != nil {
		return nil, err
	}
	if s.rep, err = ss.Rep.sum(); err != nil {
		return nil, err
	}
	if ss.Drilled {
		s.rows = []checksum.RowDiff{}
		for _, row := range ss.Rows {
			v, err := t.DecodeBound(row.Vals)
			if err != nil {
				return nil, err
			}
			s.rows = append(s.rows, checksum.RowDiff{Kind: row.Kind, Key: row.Key, Vals: v, RepHash: row.RepHash})
		}
	}
	return s, nil
}

func (s savedSum) sum() (checksum.Sum, error) {
	h, err := strconv.ParseUint(s.Hash, 16, 64)
	return checksum.Sum{Count: s.Count, Hash: h}, err
}
