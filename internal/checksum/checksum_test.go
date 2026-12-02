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

package checksum

import (
	"reflect"
	"strings"
	"testing"
)

func compositeTable() *Table {
	return &Table{
		Schema: "db", Name: "t",
		Cols: []Column{
			{Name: "a", DataType: "int", Kind: KInt},
			{Name: "b", DataType: "varchar", Kind: KString},
			{Name: "d", DataType: "decimal", Kind: KDecimal},
			{Name: "v", DataType: "text", Kind: KString, Nullable: true},
		},
		Key: []int{0, 1, 2}, KeyName: "PRIMARY",
	}
}

func TestTupleCmp(t *testing.T) {
	tb := compositeTable()
	b := Bound{int64(1), "x", "2.5"}

	gt, args := tb.tupleCmp(">", b)
	wantGT := "((`a` > ?) OR (`a` = ? AND `b` > ?) OR (`a` = ? AND `b` = ? AND `d` > CAST(? AS DECIMAL(65,30))))"
	if gt != wantGT {
		t.Errorf("> :\n got %s\nwant %s", gt, wantGT)
	}
	if want := []any{int64(1), int64(1), "x", int64(1), "x", "2.5"}; !reflect.DeepEqual(args, want) {
		t.Errorf("> args: got %v want %v", args, want)
	}

	le, _ := tb.tupleCmp("<=", b)
	wantLE := "((`a` < ?) OR (`a` = ? AND `b` < ?) OR (`a` = ? AND `b` = ? AND `d` <= CAST(? AS DECIMAL(65,30))))"
	if le != wantLE {
		t.Errorf("<=:\n got %s\nwant %s", le, wantLE)
	}
}

func TestWhereUnbounded(t *testing.T) {
	tb := compositeTable()
	if w, args := tb.where(Chunk{}); w != "1=1" || args != nil {
		t.Errorf("got %q %v", w, args)
	}
	w, _ := tb.where(Chunk{Lo: Bound{int64(1), "a", "0"}, Hi: Bound{int64(9), "z", "0"}})
	if !strings.Contains(w, ") AND (") {
		t.Errorf("both bounds expected: %s", w)
	}
}

func TestRowExprNullAndLength(t *testing.T) {
	e := compositeTable().RowExpr(Options{FloatPrecision: -1})
	// every column length-prefixed and NULL-tagged, so ('ab','c') != ('a','bc') and NULL != ''
	if strings.Count(e, "COALESCE(CONCAT(LENGTH(") != 4 || !strings.Contains(e, ",'N')") {
		t.Errorf("unexpected row expression: %s", e)
	}
}

func TestTyped(t *testing.T) {
	if v, _ := typed(KInt, []byte("-42")); v != int64(-42) {
		t.Errorf("int: %v", v)
	}
	if v, _ := typed(KUint, []byte("18446744073709551615")); v != uint64(18446744073709551615) {
		t.Errorf("uint: %v", v)
	}
	if v, _ := typed(KBinary, []byte{0, 1}); !reflect.DeepEqual(v, []byte{0, 1}) {
		t.Errorf("binary: %v", v)
	}
	// an empty binary key must stay an empty value, not NULL
	raw := []byte{}
	if v, _ := typed(KBinary, append(make([]byte, 0, len(raw)), raw...)); v.([]byte) == nil {
		t.Errorf("empty binary became nil")
	}
}

func TestDiff(t *testing.T) {
	src := &RowSet{
		Hash:  map[string]string{"id=1": "h1", "id=2": "h2", "id=3": "h3"},
		Order: []string{"id=1", "id=2", "id=3"},
		Vals:  map[string]Bound{"id=1": {int64(1)}, "id=2": {int64(2)}, "id=3": {int64(3)}},
	}
	rep := &RowSet{
		Hash:  map[string]string{"id=1": "h1", "id=2": "XX", "id=4": "h4"},
		Order: []string{"id=1", "id=2", "id=4"},
		Vals:  map[string]Bound{"id=1": {int64(1)}, "id=2": {int64(2)}, "id=4": {int64(4)}},
	}
	got := Diff(src, rep)
	want := []RowDiff{
		{"different", "id=2", Bound{int64(2)}, "XX"},
		{"missing", "id=3", Bound{int64(3)}, ""},
		{"extra", "id=4", Bound{int64(4)}, "h4"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v want %v", got, want)
	}
}

func TestJSONValues(t *testing.T) {
	b := BoundJSON(Bound{int64(-1), uint64(18446744073709551615), "2.50", []byte{0xab, 0x01}})
	want := []any{int64(-1), uint64(18446744073709551615), "2.50", "0xab01"}
	if !reflect.DeepEqual(b, want) {
		t.Errorf("got %v want %v", b, want)
	}
	if BoundJSON(nil) != nil {
		t.Error("unbounded must be nil")
	}
}

func TestBoundRoundTrip(t *testing.T) {
	tb := &Table{Cols: []Column{{Name: "u", Kind: KUint}, {Name: "b", Kind: KBinary}, {Name: "d", Kind: KDecimal}, {Name: "i", Kind: KInt}},
		Key: []int{0, 1, 2, 3}}
	in := Bound{uint64(18446744073709551615), []byte{}, "12.500", int64(-9007199254740993)}
	enc := tb.EncodeBound(in)
	out, err := tb.DecodeBound(enc)
	if err != nil || !reflect.DeepEqual(in, out) {
		t.Fatalf("round trip: %v -> %v -> %v (%v)", in, enc, out, err)
	}
	if out[1].([]byte) == nil {
		t.Error("empty binary decoded as nil")
	}
	if b, _ := tb.DecodeBound(nil); b != nil {
		t.Error("nil must stay unbounded")
	}
	if _, err := tb.DecodeBound([]string{"1"}); err == nil {
		t.Error("wrong arity accepted")
	}
}
