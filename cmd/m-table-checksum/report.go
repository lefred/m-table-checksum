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
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	"m-table-checksum/internal/checksum"
	"m-table-checksum/internal/node"
)

// reporter renders results. text keeps the human format; json writes one
// object per line (JSON Lines) with a "type" field: node, warning, table,
// summary, error.
type reporter interface {
	node(role string, n *node.Node)
	nodesDone()
	warn(table, msg string)
	start()
	table(o *tableOut)
	summary(s summaryOut)
	fatal(err error)
	fix(replica, path string, statements int)
	resume(r resumeInfo)
	replay(text, json string) // a table completed by an earlier part of the run
}

type resumeInfo struct {
	Type       string        `json:"type"`
	State      string        `json:"state"`
	Started    string        `json:"started"`
	TablesDone int           `json:"tables_done"`
	Partial    []partialInfo `json:"partial,omitempty"` // tables continuing from a checkpoint
}

type partialInfo struct {
	Table  string `json:"table"`
	Chunks int    `json:"chunks_done"`
}

func newReporter(format string, w io.Writer, maxRows int) (reporter, error) {
	switch format {
	case "text":
		return &textReporter{w: w, maxRows: maxRows}, nil
	case "json":
		e := json.NewEncoder(w)
		e.SetEscapeHTML(false)
		return &jsonReporter{w: w, e: e, maxRows: maxRows}, nil
	}
	return nil, fmt.Errorf("--output must be text or json, not %q", format)
}

type schemaDiff struct {
	Replica string `json:"replica"`
	Problem string `json:"problem"` // missing | differs
}

// tableOut is everything known about one table once it is done.
type tableOut struct {
	name       string
	t          *checksum.Table // nil if it could not be loaded
	res        *result         // nil if checksumming did not start
	err        error
	errReplica string // the replica where err happened, if any
	schema     []schemaDiff
	reps       []*node.Node
	warnings   []string // the table's warnings (kept by --resume)
	skipped    bool     // not checked (engine without snapshots)
}

func (o *tableOut) status() string {
	switch {
	case o.skipped:
		return "skipped"
	case o.err != nil:
		return "error"
	case len(o.schema) > 0:
		return "schema_diff"
	case o.res != nil && len(o.res.suspects) > 0:
		return "diff"
	}
	return "ok"
}

type summaryOut struct {
	Type        string `json:"type"`
	Tables      int    `json:"tables"`
	Differences int    `json:"differences"`
	Warnings    int    `json:"warnings"`
	Errors      int    `json:"errors"`
	SyncPoints  int    `json:"sync_points"` // taken by this run (replica applier stops)
	PausedMS    int64  `json:"paused_ms"`   // --max-lag, --max-load, --pause-file
	ExitCode    int    `json:"exit_code"`
}

// ---- text ----

type textReporter struct {
	w       io.Writer
	maxRows int
}

func (r *textReporter) node(role string, n *node.Node) {
	fmt.Fprintf(r.w, "%-8s %-22s %s %s%s\n", role, n, n.Flavor, n.Version, engineNote(n))
}
func (r *textReporter) nodesDone()         { fmt.Fprintln(r.w) }
func (r *textReporter) warn(_, msg string) { fmt.Fprintf(r.w, "WARN  %s\n", msg) }
func (r *textReporter) fatal(err error)    {}
func (r *textReporter) start() {
	fmt.Fprintf(r.w, "%-32s %7s %10s %8s %9s  %s\n", "TABLE", "CHUNKS", "ROWS", "TIME", "MAX_STALL", "STATUS")
}

func (r *textReporter) table(o *tableOut) {
	switch {
	case o.err != nil && o.errReplica != "":
		fmt.Fprintf(r.w, "ERROR %s on %s: %v\n", o.name, o.errReplica, o.err)
		return
	case o.err != nil && o.res == nil:
		fmt.Fprintf(r.w, "%-32s ERROR %v\n", o.name, o.err)
		return
	case len(o.schema) > 0:
		for _, d := range o.schema {
			what := "schema differs"
			if d.Problem == "missing" {
				what = "table missing"
			}
			fmt.Fprintf(r.w, "DIFF  %s: %s on %s\n", o.name, what, d.Replica)
		}
		fmt.Fprintf(r.w, "%-32s %7s %10s %8s %9s  %s\n", o.name, "-", "-", "-", "-", "SCHEMA DIFF")
		return
	}
	res := o.res
	perRep := make([]int, len(o.reps))
	for _, s := range res.suspects {
		perRep[s.replica]++
		r.suspect(o, s)
	}
	status := "OK"
	switch o.status() {
	case "error":
		status = "ERROR " + o.err.Error()
	case "diff":
		var parts []string
		for i, d := range perRep {
			if d > 0 {
				parts = append(parts, fmt.Sprintf("%s:%d", o.reps[i], d))
			}
		}
		status = "DIFF chunks " + strings.Join(parts, " ")
	}
	fmt.Fprintf(r.w, "%-32s %7d %10d %8s %9s  %s\n", o.name, res.chunks, res.rows,
		res.elapsed.Round(time.Millisecond), res.stall.Round(time.Millisecond), status)
}

func (r *textReporter) suspect(o *tableOut, s *suspect) {
	t := o.t
	how := "exact sync point"
	if s.seen > 1 {
		how = fmt.Sprintf("confirmed at %d sync points", s.seen)
	}
	fmt.Fprintf(r.w, "DIFF  %s chunk %d %s..%s on %s: rows %d vs %d, hash %016x vs %016x (%s)\n",
		t.FullName(), s.chunk.N, t.BoundString(s.chunk.Lo), t.BoundString(s.chunk.Hi), o.reps[s.replica],
		s.src.Count, s.rep.Count, s.src.Hash, s.rep.Hash, how)
	for i, x := range s.rows {
		if i == r.maxRows {
			fmt.Fprintf(r.w, "        ... %d more\n", len(s.rows)-i)
			break
		}
		fmt.Fprintf(r.w, "        %-9s %s\n", x.Kind, x.Key)
	}
}

func (r *textReporter) fix(replica, path string, n int) {
	fmt.Fprintf(r.w, "FIX   %s: %s (%d statement(s))\n", replica, path, n)
}

func (r *textReporter) resume(i resumeInfo) {
	fmt.Fprintf(r.w, "RESUME %s: run started %s, %d table(s) done", i.State, i.Started, i.TablesDone)
	for _, p := range i.Partial {
		fmt.Fprintf(r.w, ", %s continues after chunk %d", p.Table, p.Chunks)
	}
	fmt.Fprintln(r.w)
}

func (r *textReporter) replay(text, _ string) { fmt.Fprint(r.w, text) }

func (r *textReporter) summary(s summaryOut) {
	fmt.Fprintf(r.w, "\n%d table(s), %d difference(s), %d warning(s), %d error(s), %d sync point(s)\n", s.Tables, s.Differences, s.Warnings, s.Errors, s.SyncPoints)
}

// ---- json ----

type jsonReporter struct {
	w       io.Writer
	e       *json.Encoder
	maxRows int
}

type jsonNode struct {
	Type           string `json:"type"`
	Role           string `json:"role"`
	Addr           string `json:"addr"`
	Flavor         string `json:"flavor"`
	Version        string `json:"version"`
	BinlogInInnoDB bool   `json:"binlog_in_innodb"`
}

type jsonWarning struct {
	Type    string `json:"type"`
	Table   string `json:"table,omitempty"`
	Message string `json:"message"`
}

type jsonSum struct {
	Count int64  `json:"count"`
	Hash  string `json:"hash"` // hex: 64-bit integers are not safe in every JSON consumer
}

type jsonRow struct {
	Kind string `json:"kind"`
	Key  []any  `json:"key"`
}

type jsonDiff struct {
	Replica    string    `json:"replica"`
	Chunk      int       `json:"chunk"`
	Lo         []any     `json:"lo"` // null: unbounded; (lo, hi]
	Hi         []any     `json:"hi"`
	Source     jsonSum   `json:"source"`
	ReplicaSum jsonSum   `json:"replica_sum"`
	SyncPoints int       `json:"sync_points"` // sync points at which it mismatched
	Drilldown  bool      `json:"drilldown"`
	Rows       []jsonRow `json:"rows,omitempty"`
	RowsTotal  int       `json:"rows_total,omitempty"`
}

type jsonTable struct {
	Type        string       `json:"type"`
	Table       string       `json:"table"`
	Status      string       `json:"status"` // ok | diff | schema_diff | error
	Error       string       `json:"error,omitempty"`
	ErrReplica  string       `json:"error_replica,omitempty"`
	KeyColumns  []string     `json:"key_columns,omitempty"`
	Chunks      int          `json:"chunks"`
	Rows        int64        `json:"rows"`
	TimeMS      int64        `json:"time_ms"`
	MaxStallMS  int64        `json:"max_stall_ms"`
	SyncPoints  int          `json:"sync_points"`
	Exact       bool         `json:"exact"`
	ChunkSize   int          `json:"chunk_size,omitempty"` // last (adaptive) size
	SchemaDiffs []schemaDiff `json:"schema_diffs,omitempty"`
	Diffs       []jsonDiff   `json:"diffs,omitempty"`
}

func (r *jsonReporter) emit(v any) { _ = r.e.Encode(v) }

func (r *jsonReporter) node(role string, n *node.Node) {
	r.emit(jsonNode{"node", role, n.Addr, n.Flavor.String(), n.Version, n.EngineBinlog})
}
func (r *jsonReporter) nodesDone() {}
func (r *jsonReporter) start()     {}
func (r *jsonReporter) warn(table, msg string) {
	r.emit(jsonWarning{"warning", table, msg})
}
func (r *jsonReporter) fatal(err error) {
	r.emit(jsonWarning{Type: "error", Message: err.Error()})
}

type jsonFix struct {
	Type       string `json:"type"`
	Replica    string `json:"replica"`
	File       string `json:"file"`
	Statements int    `json:"statements"`
}

func (r *jsonReporter) fix(replica, path string, n int) {
	r.emit(jsonFix{"fix", replica, path, n})
}

func (r *jsonReporter) resume(i resumeInfo) {
	i.Type = "resume"
	r.emit(i)
}

func (r *jsonReporter) replay(_, j string) { fmt.Fprint(r.w, j) }

func (r *jsonReporter) summary(s summaryOut) {
	s.Type = "summary"
	r.emit(s)
}

func (r *jsonReporter) table(o *tableOut) {
	j := jsonTable{Type: "table", Table: o.name, Status: o.status(), SchemaDiffs: o.schema, ErrReplica: o.errReplica}
	if o.err != nil {
		j.Error = o.err.Error()
	}
	if o.t != nil {
		j.KeyColumns = o.t.KeyNames()
	}
	if res := o.res; res != nil {
		j.Chunks, j.Rows, j.SyncPoints, j.Exact = res.chunks, res.rows, res.syncs, res.exact
		j.TimeMS, j.MaxStallMS = res.elapsed.Milliseconds(), res.stall.Milliseconds()
		if o.t != nil && o.t.Key != nil {
			j.ChunkSize = res.sizer.Size()
		}
		for _, s := range res.suspects {
			d := jsonDiff{
				Replica: o.reps[s.replica].Addr, Chunk: s.chunk.N,
				Lo: checksum.BoundJSON(s.chunk.Lo), Hi: checksum.BoundJSON(s.chunk.Hi),
				Source:     jsonSum{s.src.Count, fmt.Sprintf("%016x", s.src.Hash)},
				ReplicaSum: jsonSum{s.rep.Count, fmt.Sprintf("%016x", s.rep.Hash)},
				SyncPoints: s.seen, Drilldown: s.rows != nil, RowsTotal: len(s.rows),
			}
			for i, x := range s.rows {
				if i == r.maxRows {
					break
				}
				d.Rows = append(d.Rows, jsonRow{x.Kind, checksum.BoundJSON(x.Vals)})
			}
			j.Diffs = append(j.Diffs, d)
		}
	}
	r.emit(j)
}
