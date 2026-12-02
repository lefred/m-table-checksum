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

// Package checksum builds and runs the per-chunk checksum queries. The same
// SQL runs on every node inside its synchronised snapshot transaction.
package checksum

import (
	"context"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"

	"m-table-checksum/internal/node"
)

// Bound is a typed key tuple; nil means unbounded.
type Bound []any

// Chunk is the key range (Lo, Hi]: Lo exclusive, Hi inclusive.
type Chunk struct {
	N      int
	Lo, Hi Bound
}

type Sum struct {
	Count int64
	Hash  uint64
}

type Options struct {
	FloatPrecision int // <0: compare floats as-is
}

// colExpr returns a binary-string normalisation of one column.
func (t *Table) colExpr(c Column, o Options) string {
	q := qi(c.Name)
	switch c.Kind {
	case KBinary:
		return q
	case KFloat:
		if o.FloatPrecision >= 0 {
			return fmt.Sprintf("CAST(ROUND(%s, %d) AS BINARY)", q, o.FloatPrecision)
		}
	case KJSON:
		return "CAST(CAST(" + q + " AS CHAR) AS BINARY)"
	case KBit:
		return "CAST(" + q + "+0 AS BINARY)"
	case KSpatial:
		return "ST_AsBinary(" + q + ")"
	}
	return "CAST(" + q + " AS BINARY)"
}

// RowExpr is an unambiguous binary encoding of a whole row: every column is
// length-prefixed and NULL is distinct from ”. No separator collisions.
func (t *Table) RowExpr(o Options) string {
	parts := make([]string, len(t.Cols))
	for i, c := range t.Cols {
		e := t.colExpr(c, o)
		parts[i] = fmt.Sprintf("COALESCE(CONCAT(LENGTH(%s),':',%s),'N')", e, e)
	}
	return "CONCAT(" + strings.Join(parts, ",") + ")"
}

func (t *Table) keyCols() string {
	s := make([]string, len(t.Key))
	for i, k := range t.Key {
		s[i] = qi(t.Cols[k].Name)
	}
	return strings.Join(s, ",")
}

func (t *Table) from() string {
	if t.Key == nil {
		return t.Quoted()
	}
	return t.Quoted() + " FORCE INDEX(" + qi(t.KeyName) + ")"
}

func (t *Table) ph(i int) string {
	if t.Cols[t.Key[i]].Kind == KDecimal {
		return "CAST(? AS DECIMAL(65,30))"
	}
	return "?"
}

// tupleCmp expands (k1,..,kn) > b or <= b into an index-friendly OR form.
func (t *Table) tupleCmp(op string, b Bound) (string, []any) {
	var ors []string
	var args []any
	n := len(t.Key)
	for i := 0; i < n; i++ {
		var ands []string
		for j := 0; j < i; j++ {
			ands = append(ands, qi(t.Cols[t.Key[j]].Name)+" = "+t.ph(j))
			args = append(args, b[j])
		}
		o := op
		if op == "<=" && i < n-1 {
			o = "<"
		}
		ands = append(ands, qi(t.Cols[t.Key[i]].Name)+" "+o+" "+t.ph(i))
		args = append(args, b[i])
		ors = append(ors, "("+strings.Join(ands, " AND ")+")")
	}
	return "(" + strings.Join(ors, " OR ") + ")", args
}

func (t *Table) where(c Chunk) (string, []any) {
	var conds []string
	var args []any
	if c.Lo != nil {
		s, a := t.tupleCmp(">", c.Lo)
		conds, args = append(conds, s), append(args, a...)
	}
	if c.Hi != nil {
		s, a := t.tupleCmp("<=", c.Hi)
		conds, args = append(conds, s), append(args, a...)
	}
	if len(conds) == 0 {
		return "1=1", nil
	}
	return strings.Join(conds, " AND "), args
}

// NextBoundary returns the key of the size-th row after lo, or nil if fewer
// rows remain (the caller then emits the final, open-ended chunk).
func (t *Table) NextBoundary(ctx context.Context, q node.Querier, lo Bound, size int) (Bound, error) {
	w, args := t.where(Chunk{Lo: lo})
	query := fmt.Sprintf("SELECT %s FROM %s WHERE %s ORDER BY %s LIMIT 1 OFFSET %d",
		t.keyCols(), t.from(), w, t.keyCols(), size-1)
	raw := make([][]byte, len(t.Key))
	ptrs := make([]any, len(t.Key))
	for i := range raw {
		ptrs[i] = &raw[i]
	}
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	if !rows.Next() {
		return nil, rows.Err()
	}
	if err := rows.Scan(ptrs...); err != nil {
		return nil, err
	}
	b := make(Bound, len(t.Key))
	for i, k := range t.Key {
		if b[i], err = typed(t.Cols[k].Kind, raw[i]); err != nil {
			return nil, err
		}
	}
	return b, rows.Err()
}

// typed converts a text-protocol value into a Go value that the driver will
// interpolate with the right type (no lossy int <-> string <-> double compare).
func typed(k Kind, v []byte) (any, error) {
	switch k {
	case KInt:
		return strconv.ParseInt(string(v), 10, 64)
	case KUint:
		return strconv.ParseUint(string(v), 10, 64)
	case KBinary:
		return v, nil
	}
	return string(v), nil
}

// Checksum computes COUNT(*) and the XOR of 64-bit row hashes of a chunk.
func (t *Table) Checksum(ctx context.Context, q node.Querier, c Chunk, o Options) (Sum, error) {
	w, args := t.where(c)
	query := fmt.Sprintf("SELECT COUNT(*), COALESCE(BIT_XOR(CAST(CONV(SUBSTRING(MD5(%s),1,16),16,10) AS UNSIGNED)),0) FROM %s WHERE %s",
		t.RowExpr(o), t.from(), w)
	var s Sum
	err := q.QueryRowContext(ctx, query, args...).Scan(&s.Count, &s.Hash)
	return s, err
}

// RowSet is the row-level view of one chunk on one node.
type RowSet struct {
	Hash  map[string]string // key string -> MD5(row)
	Order []string          // key strings in key order
	Vals  map[string]Bound  // key string -> typed key values
}

// RowHashes returns the hash and key values of every row of the chunk.
func (t *Table) RowHashes(ctx context.Context, q node.Querier, c Chunk, o Options) (*RowSet, error) {
	w, args := t.where(c)
	query := fmt.Sprintf("SELECT %s, MD5(%s) FROM %s WHERE %s ORDER BY %s",
		t.keyCols(), t.RowExpr(o), t.from(), w, t.keyCols())
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	n := len(t.Key)
	raw := make([][]byte, n+1)
	ptrs := make([]any, n+1)
	for i := range raw {
		ptrs[i] = &raw[i]
	}
	rs := &RowSet{Hash: map[string]string{}, Vals: map[string]Bound{}}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		k := t.keyString(raw[:n])
		rs.Hash[k] = string(raw[n])
		rs.Order = append(rs.Order, k)
		vals := make(Bound, n)
		for i, idx := range t.Key {
			// copy: Scan reuses raw; keep an empty value non-nil (nil would be sent as NULL)
			if vals[i], err = typed(t.Cols[idx].Kind, append(make([]byte, 0, len(raw[i])), raw[i]...)); err != nil {
				return nil, err
			}
		}
		rs.Vals[k] = vals
	}
	return rs, rows.Err()
}

// JSONValue makes a typed key value safe for JSON: binary as 0x-prefixed hex,
// integers as numbers, everything else (DECIMAL included) as a string.
func JSONValue(v any) any {
	if b, ok := v.([]byte); ok {
		return "0x" + hex.EncodeToString(b)
	}
	return v
}

// KeyNames returns the chunking key's column names (nil without a key).
func (t *Table) KeyNames() []string {
	if t.Key == nil {
		return nil
	}
	s := make([]string, len(t.Key))
	for i, k := range t.Key {
		s[i] = t.Cols[k].Name
	}
	return s
}

// BoundJSON renders a bound for JSON; nil means unbounded.
func BoundJSON(b Bound) []any {
	if b == nil {
		return nil
	}
	out := make([]any, len(b))
	for i, v := range b {
		out[i] = JSONValue(v)
	}
	return out
}

func (t *Table) keyString(vals [][]byte) string {
	s := make([]string, len(vals))
	for i, v := range vals {
		c := t.Cols[t.Key[i]]
		switch c.Kind {
		case KInt, KUint, KDecimal:
			s[i] = c.Name + "=" + string(v)
		case KBinary:
			s[i] = c.Name + "=0x" + hex.EncodeToString(v)
		default:
			s[i] = c.Name + "=" + strconv.Quote(string(v))
		}
	}
	return strings.Join(s, ",")
}

// BoundString renders a bound for humans.
func (t *Table) BoundString(b Bound) string {
	if b == nil {
		return "∞"
	}
	s := make([]string, len(b))
	for i, v := range b {
		if bs, ok := v.([]byte); ok {
			s[i] = "0x" + hex.EncodeToString(bs)
		} else {
			s[i] = fmt.Sprint(v)
		}
	}
	return "(" + strings.Join(s, ",") + ")"
}

type RowDiff struct {
	Kind    string // missing | extra | different
	Key     string // human-readable, also the identity used across checks
	Vals    Bound  // typed key values, in KeyNames order
	RepHash string // MD5 of the replica row (extra, different)
}

// Diff compares source and replica row hashes of the same chunk.
func Diff(src, rep *RowSet) []RowDiff {
	var out []RowDiff
	for _, k := range src.Order {
		h, ok := rep.Hash[k]
		switch {
		case !ok:
			out = append(out, RowDiff{"missing", k, src.Vals[k], ""})
		case h != src.Hash[k]:
			out = append(out, RowDiff{"different", k, src.Vals[k], h})
		}
	}
	for _, k := range rep.Order {
		if _, ok := src.Hash[k]; !ok {
			out = append(out, RowDiff{"extra", k, rep.Vals[k], rep.Hash[k]})
		}
	}
	return out
}

// EncodeBound renders a key bound as strings for a state file: binary as hex,
// everything else as its text form. nil stays nil (unbounded). JSON numbers
// would lose 64-bit integers.
func (t *Table) EncodeBound(b Bound) []string {
	if b == nil {
		return nil
	}
	out := make([]string, len(b))
	for i, v := range b {
		switch x := v.(type) {
		case []byte:
			out[i] = hex.EncodeToString(x)
		case int64:
			out[i] = strconv.FormatInt(x, 10)
		case uint64:
			out[i] = strconv.FormatUint(x, 10)
		default:
			out[i] = fmt.Sprint(x)
		}
	}
	return out
}

// DecodeBound is the inverse of EncodeBound, typed by the key's columns.
func (t *Table) DecodeBound(s []string) (Bound, error) {
	if s == nil {
		return nil, nil
	}
	if len(s) != len(t.Key) {
		return nil, fmt.Errorf("bound has %d values, key has %d columns", len(s), len(t.Key))
	}
	b := make(Bound, len(s))
	for i, v := range s {
		k := t.Cols[t.Key[i]].Kind
		raw := []byte(v)
		if k == KBinary {
			var err error
			if raw, err = hex.DecodeString(v); err != nil {
				return nil, err
			}
		}
		var err error
		if b[i], err = typed(k, raw); err != nil {
			return nil, err
		}
	}
	return b, nil
}
