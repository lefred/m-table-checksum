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
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"m-table-checksum/internal/checksum"
	"m-table-checksum/internal/node"
)

func testChecker(t *testing.T, path string, out *bytes.Buffer) *checker {
	t.Helper()
	ck := &checker{
		cfg:  config{chunkSize: 10000, chunkSizeMax: 200000, chunkTime: 500 * time.Millisecond, maxDiffRows: 20, drilldown: true, fixDir: "x"},
		src:  &node.Node{Addr: "src:3306"},
		reps: []*node.Node{{Addr: "r1:3306"}, {Addr: "r2:3306"}},
		rep:  &textReporter{w: out, maxRows: 20},
	}
	ck.cfg.ck.FloatPrecision = -1
	st, _, err := openState(path, ck.runKey())
	if err != nil {
		t.Fatal(err)
	}
	ck.state = st
	return ck
}

func TestCheckpointRestore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	var buf bytes.Buffer
	ck := testChecker(t, path, &buf)
	o := sampleOut()
	tb, res := o.t, o.res
	res.start = time.Now().Add(-3 * time.Second)
	res.exact = false
	res.sizer = checksum.NewSizer(40000, 200000, 500*time.Millisecond)
	s := res.suspects[0]
	s.rows = append(s.rows, checksum.RowDiff{Kind: "different", Key: "a=9,b=\"\"", Vals: checksum.Bound{int64(9), ""}, RepHash: "abc"})
	s.fix, s.fixGTID, s.fixSkipped = []string{"DELETE …;"}, "0-1-42", 1
	lo := checksum.Bound{int64(4242), "b-1"}
	ck.checkpoint(tb, lo, res, false)

	// a new process
	ck2 := testChecker(t, path, &buf)
	if !ck2.state.resumed {
		t.Fatal("state not resumed")
	}
	res2 := &result{start: time.Now(), exact: true, sizer: checksum.NewSizer(10000, 200000, 0)}
	lo2, done, ok := ck2.restore(tb, res2)
	if !ok || done {
		t.Fatalf("restore ok=%v done=%v", ok, done)
	}
	if !reflect.DeepEqual(lo2, lo) {
		t.Errorf("lo %v, want %v", lo2, lo)
	}
	if res2.chunks != res.chunks || res2.rows != res.rows || res2.syncs != res.syncs || res2.exact || res2.sizer.Size() != 40000 {
		t.Errorf("counters: %+v", res2)
	}
	if e := time.Since(res2.start); e < 3*time.Second || e > 4*time.Second {
		t.Errorf("elapsed not carried over: %v", e)
	}
	got := res2.suspects[0]
	if !reflect.DeepEqual(got.chunk, s.chunk) || got.replica != 1 || got.src != s.src || got.rep != s.rep ||
		got.seen != s.seen || !reflect.DeepEqual(got.rows, s.rows) || !reflect.DeepEqual(got.fix, s.fix) ||
		got.fixGTID != s.fixGTID || got.fixSkipped != 1 {
		t.Errorf("suspect:\n got %+v\nwant %+v", got, s)
	}

	// schema changed since: start over
	changed := *tb
	changed.Cols = append(append([]checksum.Column{}, tb.Cols...), checksum.Column{Name: "new", DataType: "int"})
	if _, _, ok := ck2.restore(&changed, &result{sizer: res2.sizer}); ok {
		t.Error("restored a table whose schema changed")
	}
}

func TestDoneReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	var first bytes.Buffer
	ck := testChecker(t, path, &first)
	o := sampleOut()
	o.warnings = []string{"test.t2: a warning"}
	ck.rep.table(o) // what the first run printed
	parts := map[string]*fixPart{"r2:3306": {Body: "\n-- fix\nDELETE …;\n", Statements: 1}}
	ck.tableDone("test.t2", o, parts)
	ck.tableDone("test.err", &tableOut{name: "test.err", err: os.ErrDeadlineExceeded}, nil)

	var second bytes.Buffer
	ck2 := testChecker(t, path, &second)
	if ck2.doneTable("test.err") != nil {
		t.Error("a table in error must not be recorded as done")
	}
	d := ck2.doneTable("test.t2")
	if d == nil {
		t.Fatal("done table not saved")
	}
	ck2.replay(d)
	if want := "WARN  test.t2: a warning\n" + first.String(); second.String() != want {
		t.Errorf("replay:\n%s\nwant:\n%s", second.String(), want)
	}
	if ck2.diffs != 1 || ck2.warnings != 1 || ck2.fixes[1].statements != 1 || !strings.Contains(ck2.fixes[1].body.String(), "DELETE") {
		t.Errorf("counts after replay: diffs=%d warnings=%d fixes=%+v", ck2.diffs, ck2.warnings, ck2.fixes)
	}
}

func TestOpenState(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	var buf bytes.Buffer
	ck := testChecker(t, path, &buf)
	ck.state.Finished = true
	if err := ck.state.save(); err != nil {
		t.Fatal(err)
	}
	st, note, err := openState(path, ck.runKey())
	if err != nil || st.resumed || !strings.Contains(note, "finished") {
		t.Errorf("finished run: resumed=%v note=%q err=%v", st.resumed, note, err)
	}

	ck.state.Finished = false
	_ = ck.state.save()
	other := ck.runKey()
	other.Replicas = []string{"r1:3306"}
	if _, _, err := openState(path, other); err == nil || !strings.Contains(err.Error(), "other settings") {
		t.Errorf("different run accepted: %v", err)
	}

	bad := filepath.Join(dir, "bad.json")
	_ = os.WriteFile(bad, []byte("not json"), 0o600)
	if _, _, err := openState(bad, other); err == nil {
		t.Error("corrupt state accepted")
	}
	if _, err := os.Stat(path + ".tmp"); err == nil {
		t.Error("temporary file left behind")
	}
}

// The done log survives a torn last line, and a fresh run removes it.
func TestDoneLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	var buf bytes.Buffer
	ck := testChecker(t, path, &buf)
	o := sampleOut()
	ck.tableDone("test.t2", o, nil)
	ck.tableDone("test.t9", &tableOut{name: "test.t9", skipped: true, warnings: []string{"w"}}, nil)
	// a crash while appending a third line
	f, _ := os.OpenFile(path+".done", os.O_WRONLY|os.O_APPEND, 0)
	_, _ = f.WriteString(`{"table":"test.t3","done":{"stat`)
	f.Close()
	b, _ := os.ReadFile(path)
	if strings.Contains(string(b), "DIFF") {
		t.Error("the state file must not hold the done tables' output")
	}

	ck2 := testChecker(t, path, &buf)
	if ck2.doneTable("test.t2") == nil || ck2.doneTable("test.t9") == nil || ck2.doneTable("test.t3") != nil {
		t.Fatalf("done tables: %v", ck2.state.Done)
	}

	ck2.state.Finished = true
	ck2.saveState()
	ck3 := testChecker(t, path, &buf)
	if len(ck3.state.Done) != 0 {
		t.Error("a new run must start with no done table")
	}
	if _, err := os.Stat(path + ".done"); err == nil {
		t.Error("the done log of the finished run was not removed")
	}
}
