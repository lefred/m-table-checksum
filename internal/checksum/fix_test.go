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
	"strings"
	"testing"
)

func fixTable() *Table {
	return &Table{
		Schema: "db", Name: "t",
		Cols: []Column{
			{Name: "a", DataType: "int", Kind: KInt},
			{Name: "b", DataType: "varchar", Kind: KString, Charset: "latin1"},
			{Name: "v", DataType: "text", Kind: KString, Charset: "utf8mb4", Nullable: true},
			{Name: "g", DataType: "int", Kind: KInt, Generated: true},
		},
		Key: []int{0, 1}, KeyName: "PRIMARY",
	}
}

func TestLiteralExpressions(t *testing.T) {
	tb := fixTable()
	if got := tb.literal(tb.Cols[1]); got != "IF(`b` IS NULL, 'NULL', CONCAT('_latin1 X''', HEX(`b`), ''''))" {
		t.Errorf("string literal: %s", got)
	}
	if got := tb.literal(Column{Name: "x", Kind: KBinary}); !strings.Contains(got, "CONCAT('X''', HEX(`x`), '''')") {
		t.Errorf("binary literal: %s", got)
	}
	if got := tb.literal(Column{Name: "d", Kind: KTemporal}); got != "IF(`d` IS NULL, 'NULL', QUOTE(`d`))" {
		t.Errorf("temporal literal: %s", got)
	}
}

func TestFixSQL(t *testing.T) {
	tb := fixTable()
	o := Options{FloatPrecision: -1}
	src := []string{"7", "_latin1 X'622D33'", "NULL", "14"}

	ins := tb.FixSQL(RowDiff{Kind: "missing"}, src, nil, o)
	want := "INSERT INTO `db`.`t` (`a`, `b`, `v`) SELECT 7, _latin1 X'622D33', NULL FROM DUAL " +
		"WHERE NOT EXISTS (SELECT 1 FROM `db`.`t` WHERE `a` = 7 AND `b` = _latin1 X'622D33');"
	if ins != want {
		t.Errorf("insert:\n got %s\nwant %s", ins, want)
	}

	upd := tb.FixSQL(RowDiff{Kind: "different", RepHash: "abc"}, src, nil, o)
	if !strings.HasPrefix(upd, "UPDATE `db`.`t` SET `v` = NULL WHERE `a` = 7 AND `b` = _latin1 X'622D33' AND MD5(CONCAT(") ||
		!strings.HasSuffix(upd, ") = 'abc';") || strings.Contains(upd, "`g` =") {
		t.Errorf("update: %s", upd)
	}

	del := tb.FixSQL(RowDiff{Kind: "extra", RepHash: "def"}, nil, src, o)
	if !strings.HasPrefix(del, "DELETE FROM `db`.`t` WHERE `a` = 7 AND `b` = _latin1 X'622D33' AND MD5(") ||
		!strings.HasSuffix(del, ") = 'def';") {
		t.Errorf("delete: %s", del)
	}

	keyOnly := &Table{Schema: "db", Name: "k", Cols: tb.Cols[:2], Key: []int{0, 1}}
	if s := keyOnly.FixSQL(RowDiff{Kind: "different"}, src[:2], nil, o); s != "" {
		t.Errorf("all-key table cannot have an update: %s", s)
	}
}
