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
	"fmt"
	"strings"

	"m-table-checksum/internal/node"
)

// Fix SQL turns a replica row into the source row as seen at a sync point.
// Values are rendered as SQL literals by the server itself, so they are
// byte-exact: strings as _charset X'..' (no conversion, and an index lookup
// on a string key keeps the column's collation), binary as X'..', numbers
// as text, temporal values quoted (in the session time zone, +00:00).

// literal is a SQL expression that renders column c of the current row as a
// SQL literal (the string 'NULL' for NULL).
func (t *Table) literal(c Column) string {
	q := qi(c.Name)
	var e string
	switch c.Kind {
	case KInt, KUint, KDecimal, KFloat:
		e = "CAST(" + q + " AS CHAR)"
	case KString:
		if c.Charset != "" {
			e = "CONCAT('_" + c.Charset + " X''', HEX(" + q + "), '''')"
		} else {
			e = "QUOTE(" + q + ")"
		}
	case KBinary:
		e = "CONCAT('X''', HEX(" + q + "), '''')"
	case KJSON:
		e = "CONCAT('CAST(_utf8mb4 X''', HEX(CONVERT(CAST(" + q + " AS CHAR) USING utf8mb4)), ''' AS JSON)')"
	case KBit:
		e = "CAST(" + q + "+0 AS CHAR)"
	case KSpatial:
		e = "CONCAT('ST_GeomFromWKB(X''', HEX(ST_AsBinary(" + q + ")), ''', ', ST_SRID(" + q + "), ')')"
	default: // temporal and anything else: a quoted, escaped string
		e = "QUOTE(" + q + ")"
	}
	return "IF(" + q + " IS NULL, 'NULL', " + e + ")"
}

// keyEq is the equality predicate on the chunking key for one bound.
func (t *Table) keyEq(b Bound) (string, []any) {
	parts := make([]string, len(t.Key))
	for i, k := range t.Key {
		parts[i] = qi(t.Cols[k].Name) + " = " + t.ph(i)
	}
	return "(" + strings.Join(parts, " AND ") + ")", b
}

const literalBatch = 200

// Literals returns, for each key that exists on q, the SQL literal of every
// column (in Cols order), indexed by key string (as in RowSet).
func (t *Table) Literals(ctx context.Context, q node.Querier, keys []Bound) (map[string][]string, error) {
	out := map[string][]string{}
	lits := make([]string, len(t.Cols))
	for i, c := range t.Cols {
		lits[i] = t.literal(c)
	}
	n := len(t.Key)
	for start := 0; start < len(keys); start += literalBatch {
		batch := keys[start:min(start+literalBatch, len(keys))]
		var ors []string
		var args []any
		for _, k := range batch {
			s, a := t.keyEq(k)
			ors, args = append(ors, s), append(args, a...)
		}
		query := fmt.Sprintf("SELECT %s, %s FROM %s WHERE %s",
			t.keyCols(), strings.Join(lits, ", "), t.from(), strings.Join(ors, " OR "))
		rows, err := q.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, err
		}
		raw := make([][]byte, n+len(t.Cols))
		ptrs := make([]any, len(raw))
		for i := range raw {
			ptrs[i] = &raw[i]
		}
		for rows.Next() {
			if err := rows.Scan(ptrs...); err != nil {
				rows.Close()
				return nil, err
			}
			vals := make([]string, len(t.Cols))
			for i := range t.Cols {
				vals[i] = string(raw[n+i])
			}
			out[t.keyString(raw[:n])] = vals
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// whereKey is the key predicate with literal values.
func (t *Table) whereKey(lits []string) string {
	parts := make([]string, len(t.Key))
	for i, k := range t.Key {
		parts[i] = qi(t.Cols[k].Name) + " = " + lits[k]
	}
	return strings.Join(parts, " AND ")
}

// FixSQL returns the statement that turns the replica row into the source
// row. src holds the source literals (missing, different), rep the replica
// literals (extra). The statement only changes the row if it is still in the
// state seen at the sync point: absent for an insert, same MD5 for an update
// or a delete. It returns "" when there is nothing to write.
func (t *Table) FixSQL(d RowDiff, src, rep []string, o Options) string {
	guard := fmt.Sprintf("MD5(%s) = '%s'", t.RowExpr(o), d.RepHash)
	switch d.Kind {
	case "missing":
		var cols, vals []string
		for i, c := range t.Cols {
			if !c.Generated {
				cols, vals = append(cols, qi(c.Name)), append(vals, src[i])
			}
		}
		return fmt.Sprintf("INSERT INTO %s (%s) SELECT %s FROM DUAL WHERE NOT EXISTS (SELECT 1 FROM %s WHERE %s);",
			t.Quoted(), strings.Join(cols, ", "), strings.Join(vals, ", "), t.Quoted(), t.whereKey(src))
	case "extra":
		return fmt.Sprintf("DELETE FROM %s WHERE %s AND %s;", t.Quoted(), t.whereKey(rep), guard)
	case "different":
		key := map[int]bool{}
		for _, k := range t.Key {
			key[k] = true
		}
		var sets []string
		for i, c := range t.Cols {
			if !c.Generated && !key[i] {
				sets = append(sets, qi(c.Name)+" = "+src[i])
			}
		}
		if len(sets) == 0 {
			return ""
		}
		return fmt.Sprintf("UPDATE %s SET %s WHERE %s AND %s;", t.Quoted(), strings.Join(sets, ", "), t.whereKey(src), guard)
	}
	return ""
}

// FixRows builds the fix statements for the differing rows of one chunk:
// deletes first (an extra row may hold a unique value a missing row needs),
// then updates, then inserts. Literals are read inside the sync point's
// snapshots (srcQ, repQ), so they are the values at G. Rows that vanished
// from the snapshot in between are reported in skipped.
func (t *Table) FixRows(ctx context.Context, srcQ, repQ node.Querier, rows []RowDiff, o Options) (stmts []string, skipped int, err error) {
	var srcKeys, repKeys []Bound
	for _, d := range rows {
		if d.Kind == "extra" {
			repKeys = append(repKeys, d.Vals)
		} else {
			srcKeys = append(srcKeys, d.Vals)
		}
	}
	srcLits, err := t.Literals(ctx, srcQ, srcKeys)
	if err != nil {
		return nil, 0, err
	}
	repLits, err := t.Literals(ctx, repQ, repKeys)
	if err != nil {
		return nil, 0, err
	}
	for _, kind := range []string{"extra", "different", "missing"} {
		for _, d := range rows {
			if d.Kind != kind {
				continue
			}
			var s string
			if kind == "extra" {
				if l, ok := repLits[d.Key]; ok {
					s = t.FixSQL(d, nil, l, o)
				}
			} else if l, ok := srcLits[d.Key]; ok {
				s = t.FixSQL(d, l, nil, o)
			}
			if s == "" {
				skipped++
				continue
			}
			stmts = append(stmts, s)
		}
	}
	return stmts, skipped, nil
}
