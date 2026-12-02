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
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"m-table-checksum/internal/checksum"
)

// Chunks complete out of order across workers: checkpoints must only cover
// the contiguous prefix of completed chunks, with the suspects inside it.
func TestWatermarkCheckpoint(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	var buf bytes.Buffer
	ck := testChecker(t, path, &buf)
	tb := sampleOut().t
	res := &result{start: time.Now(), exact: true, sizer: checksum.NewSizer(1000, 200000, 0)}
	tr := newTableRun(tb, res, nil)

	b := func(a int64) checksum.Bound { return checksum.Bound{a, "x"} }
	c1 := checksum.Chunk{N: 1, Lo: nil, Hi: b(10)}
	c2 := checksum.Chunk{N: 2, Lo: b(10), Hi: b(20)}
	c3 := checksum.Chunk{N: 3, Lo: b(20), Hi: nil}
	tr.next, tr.exhausted, tr.lo = 3, true, nil

	one := func(c checksum.Chunk, rows int64) ([]checksum.Chunk, [][]checksum.Sum, [][]time.Duration) {
		s := checksum.Sum{Count: rows, Hash: 1}
		d := time.Millisecond
		return []checksum.Chunk{c}, [][]checksum.Sum{{s}, {s}, {s}}, [][]time.Duration{{d}, {d}, {d}}
	}
	partial := func() *progress { return ck.state.Partial[tb.FullName()] }

	// chunk 2 first (with a suspect): nothing contiguous yet
	ch, sums, durs := one(c2, 100)
	tr.complete(ck, ch, sums, durs, []*suspect{{chunk: c2, replica: 0, seen: 1}})
	if p := partial(); p.Chunks != 0 || p.Lo != nil || len(p.Suspects) != 0 || p.Done {
		t.Fatalf("after chunk 2: %+v", p)
	}
	// chunk 3 (the last): still waiting for chunk 1
	ch, sums, durs = one(c3, 5)
	tr.complete(ck, ch, sums, durs, nil)
	if p := partial(); p.Chunks != 0 || p.Done {
		t.Fatalf("after chunk 3: %+v", p)
	}
	// chunk 1 closes the gap: everything is done
	ch, sums, durs = one(c1, 100)
	tr.complete(ck, ch, sums, durs, nil)
	p := partial()
	if p.Chunks != 3 || p.Rows != 205 || !p.Done || p.Lo != nil || len(p.Suspects) != 1 || p.Suspects[0].Chunk != 2 {
		t.Fatalf("after chunk 1: %+v", p)
	}
	if res.chunks != 3 || res.rows != 205 {
		t.Errorf("result counters: %d chunks, %d rows", res.chunks, res.rows)
	}

	// a middle state: 1 and 2 done, 3 not
	ck2 := testChecker(t, filepath.Join(t.TempDir(), "s2.json"), &buf)
	res2 := &result{start: time.Now(), exact: true, sizer: checksum.NewSizer(1000, 200000, 0)}
	tr2 := newTableRun(tb, res2, nil)
	tr2.next, tr2.exhausted = 3, true
	for _, c := range []checksum.Chunk{c2, c1} {
		ch, sums, durs := one(c, 100)
		tr2.complete(ck2, ch, sums, durs, nil)
	}
	p2 := ck2.state.Partial[tb.FullName()]
	if p2.Chunks != 2 || p2.Done || !reflect.DeepEqual(p2.Lo, tb.EncodeBound(b(20))) {
		t.Fatalf("middle: %+v", p2)
	}
}
