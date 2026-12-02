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
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"m-table-checksum/internal/checksum"
	"m-table-checksum/internal/node"
)

func sampleOut() *tableOut {
	t := &checksum.Table{Schema: "test", Name: "t2",
		Cols: []checksum.Column{{Name: "a", Kind: checksum.KInt}, {Name: "b", Kind: checksum.KString}},
		Key:  []int{0, 1}, KeyName: "PRIMARY"}
	reps := []*node.Node{{Addr: "r1:3306"}, {Addr: "r2:3306"}}
	res := &result{chunks: 2, rows: 10000, elapsed: 1196 * time.Millisecond, stall: 221 * time.Millisecond,
		syncs: 3, sizer: checksum.NewSizer(10000, 200000, 0)}
	res.suspects = []*suspect{{
		chunk:   checksum.Chunk{N: 1, Hi: checksum.Bound{int64(999), "b-9"}},
		replica: 1, seen: 3,
		src:  checksum.Sum{Count: 10000, Hash: 0xa895756e3d3107b3},
		rep:  checksum.Sum{Count: 9999, Hash: 0x24b568c239fb68a9},
		rows: []checksum.RowDiff{{Kind: "missing", Key: `a=7,b="b-3"`, Vals: []any{int64(7), "b-3"}}},
	}}
	return &tableOut{name: "test.t2", t: t, res: res, reps: reps}
}

func TestTextReporterUnchanged(t *testing.T) {
	var b bytes.Buffer
	r, _ := newReporter("text", &b, 20)
	r.table(sampleOut())
	want := `DIFF  test.t2 chunk 1 ∞..(999,b-9) on r2:3306: rows 10000 vs 9999, hash a895756e3d3107b3 vs 24b568c239fb68a9 (confirmed at 3 sync points)
        missing   a=7,b="b-3"
test.t2                                2      10000   1.196s     221ms  DIFF chunks r2:3306:1
`
	if b.String() != want {
		t.Errorf("got:\n%s\nwant:\n%s", b.String(), want)
	}
}

func TestJSONReporter(t *testing.T) {
	var b bytes.Buffer
	r, _ := newReporter("json", &b, 20)
	r.warn("test.t3", "no key")
	r.table(sampleOut())
	r.table(&tableOut{name: "test.x", err: errors.New("boom"), errReplica: "r1:3306"})
	r.summary(summaryOut{Tables: 2, Differences: 1, Errors: 1, ExitCode: 2})

	raw := b.String()
	var lines []map[string]any
	sc := bufio.NewScanner(strings.NewReader(raw))
	for sc.Scan() {
		var m map[string]any
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			t.Fatalf("not JSON: %s", sc.Text())
		}
		lines = append(lines, m)
	}
	if len(lines) != 4 {
		t.Fatalf("got %d lines", len(lines))
	}
	types := []string{"warning", "table", "table", "summary"}
	for i, ty := range types {
		if lines[i]["type"] != ty {
			t.Errorf("line %d type %v, want %s", i, lines[i]["type"], ty)
		}
	}
	tb := lines[1]
	if tb["status"] != "diff" || tb["time_ms"] != float64(1196) {
		t.Errorf("table line: %v", tb)
	}
	d := tb["diffs"].([]any)[0].(map[string]any)
	if d["replica"] != "r2:3306" || d["lo"] != nil || d["sync_points"] != float64(3) {
		t.Errorf("diff: %v", d)
	}
	if hi, _ := json.Marshal(d["hi"]); string(hi) != `[999,"b-9"]` {
		t.Errorf("hi: %s", hi)
	}
	if src := d["source"].(map[string]any); src["hash"] != "a895756e3d3107b3" {
		t.Errorf("hash: %v", src)
	}
	if !strings.Contains(raw, `"rows":[{"kind":"missing","key":[7,"b-3"]}]`) {
		row, _ := json.Marshal(d["rows"])
		t.Errorf("rows: %s", row)
	}
	if lines[2]["status"] != "error" || lines[2]["error_replica"] != "r1:3306" {
		t.Errorf("error table: %v", lines[2])
	}
	if lines[3]["exit_code"] != float64(2) {
		t.Errorf("summary: %v", lines[3])
	}
}
