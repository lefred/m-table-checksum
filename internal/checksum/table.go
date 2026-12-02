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
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"m-table-checksum/internal/node"
)

type Kind int

const (
	KOther Kind = iota
	KInt
	KUint
	KDecimal
	KFloat
	KString
	KBinary
	KTemporal
	KJSON
	KBit
	KSpatial
)

type Column struct {
	Name       string
	DataType   string
	ColumnType string
	Nullable   bool
	Kind       Kind
	Charset    string // character set of string columns, "" otherwise
	Generated  bool   // VIRTUAL/STORED generated: never written by fixes
}

type Table struct {
	Schema, Name, Engine string
	Cols                 []Column
	Key                  []int  // indexes into Cols of the chunking key; nil = no usable key
	KeyName              string // PRIMARY or the unique index name
	EstRows              int64  // information_schema estimate, for planning only
}

var ErrNotFound = errors.New("table not found")

func (t *Table) FullName() string { return t.Schema + "." + t.Name }
func (t *Table) Quoted() string   { return qi(t.Schema) + "." + qi(t.Name) }

// Signature is what must be equal on every node for checksums to be comparable.
// Uses DATA_TYPE rather than COLUMN_TYPE so int(11) vs int does not matter.
func (t *Table) Signature() string {
	var b strings.Builder
	for _, c := range t.Cols {
		fmt.Fprintf(&b, "%s:%s,", c.Name, c.DataType)
	}
	b.WriteString("key=")
	for _, k := range t.Key {
		b.WriteString(t.Cols[k].Name + ",")
	}
	return b.String()
}

func kindOf(dataType, colType string) Kind {
	switch dataType {
	case "tinyint", "smallint", "mediumint", "int", "integer", "bigint":
		if strings.Contains(colType, "unsigned") {
			return KUint
		}
		return KInt
	case "decimal", "numeric":
		return KDecimal
	case "float", "double", "real":
		return KFloat
	case "char", "varchar", "tinytext", "text", "mediumtext", "longtext", "enum", "set":
		return KString
	case "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob":
		return KBinary
	case "date", "datetime", "timestamp", "time", "year":
		return KTemporal
	case "json":
		return KJSON
	case "bit":
		return KBit
	case "geometry", "point", "linestring", "polygon", "multipoint", "multilinestring",
		"multipolygon", "geometrycollection", "geomcollection":
		return KSpatial
	}
	return KOther
}

// isGenerated matches VIRTUAL/STORED/PERSISTENT generated columns, but not
// MySQL's DEFAULT_GENERATED (a column with an expression default).
func isGenerated(extra string) bool {
	for _, k := range []string{"virtual generated", "stored generated", "persistent generated"} {
		if strings.Contains(extra, k) {
			return true
		}
	}
	return false
}

// LoadTable reads column and key metadata from information_schema.
func LoadTable(ctx context.Context, q node.Querier, schema, name string) (*Table, error) {
	t := &Table{Schema: schema, Name: name}
	err := q.QueryRowContext(ctx,
		"SELECT COALESCE(ENGINE,''), COALESCE(TABLE_ROWS,0) FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?",
		schema, name).Scan(&t.Engine, &t.EstRows)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	} else if err != nil {
		return nil, err
	}

	rows, err := node.RowMaps(ctx, q, `SELECT COLUMN_NAME AS n, LOWER(DATA_TYPE) AS dt, LOWER(COLUMN_TYPE) AS ct, IS_NULLABLE AS nl,
		COALESCE(CHARACTER_SET_NAME,'') AS cs, LOWER(EXTRA) AS ex
		FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY ORDINAL_POSITION`, schema, name)
	if err != nil {
		return nil, err
	}
	idx := map[string]int{}
	for _, r := range rows {
		idx[r["n"]] = len(t.Cols)
		t.Cols = append(t.Cols, Column{
			Name: r["n"], DataType: r["dt"], ColumnType: r["ct"],
			Nullable: r["nl"] == "YES", Kind: kindOf(r["dt"], r["ct"]),
			Charset: r["cs"], Generated: isGenerated(r["ex"]),
		})
	}

	// Chunking key: PRIMARY, else the first UNIQUE index on NOT NULL, non-prefix columns.
	keys, err := node.RowMaps(ctx, q, `SELECT INDEX_NAME AS i, COLUMN_NAME AS c, NON_UNIQUE AS nu, COALESCE(SUB_PART,'') AS sp
		FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=? AND TABLE_NAME=?
		ORDER BY INDEX_NAME='PRIMARY' DESC, INDEX_NAME, SEQ_IN_INDEX`, schema, name)
	if err != nil {
		return nil, err
	}
	type cand struct {
		cols []int
		ok   bool
	}
	cands := map[string]*cand{}
	var order []string
	for _, k := range keys {
		c, seen := cands[k["i"]]
		if !seen {
			c = &cand{ok: k["nu"] == "0"}
			cands[k["i"]] = c
			order = append(order, k["i"])
		}
		ci, found := idx[k["c"]]
		if !found || k["sp"] != "" || t.Cols[ci].Nullable {
			c.ok = false
			continue
		}
		c.cols = append(c.cols, ci)
	}
	for _, name := range order {
		if c := cands[name]; c.ok && len(c.cols) > 0 {
			t.Key, t.KeyName = c.cols, name
			break
		}
	}
	return t, nil
}

// Filter selects which tables to check.
type Filter struct {
	Databases, IgnoreDatabases, Tables, IgnoreTables map[string]bool
}

func (f Filter) match(db, tbl string) bool {
	full := db + "." + tbl
	if len(f.Databases) > 0 && !f.Databases[db] {
		return false
	}
	if len(f.Tables) > 0 && !f.Tables[full] {
		return false
	}
	return !f.IgnoreDatabases[db] && !f.IgnoreTables[full]
}

// ListTables returns "schema.table" names of base tables on the source.
func ListTables(ctx context.Context, q node.Querier, f Filter) ([][2]string, error) {
	rows, err := node.RowMaps(ctx, q, `SELECT TABLE_SCHEMA AS s, TABLE_NAME AS t FROM information_schema.TABLES
		WHERE TABLE_TYPE='BASE TABLE'
		AND TABLE_SCHEMA NOT IN ('mysql','sys','information_schema','performance_schema')
		ORDER BY TABLE_SCHEMA, TABLE_NAME`)
	if err != nil {
		return nil, err
	}
	var out [][2]string
	for _, r := range rows {
		if f.match(r["s"], r["t"]) {
			out = append(out, [2]string{r["s"], r["t"]})
		}
	}
	return out, nil
}

func qi(s string) string { return "`" + strings.ReplaceAll(s, "`", "``") + "`" }
