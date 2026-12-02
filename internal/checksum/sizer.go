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

import "time"

// Sizer adapts the chunk size so that one chunk takes about Target on the
// slowest node, like pt-table-checksum's --chunk-time. The rate is a weighted
// average (older observations decay by sizerWeight), so one cold or contended
// chunk does not swing the size. The size changes only in Adjust, called
// between batches: it can at most double per batch but can shrink at once.
type Sizer struct {
	Target   time.Duration // 0: fixed size
	Min, Max int

	size int
	n, t float64 // decayed sums of rows and seconds
}

const sizerWeight = 0.75

func NewSizer(initial, max int, target time.Duration) *Sizer {
	min := 100
	if initial < min {
		min = initial
	}
	if max < initial {
		max = initial
	}
	return &Sizer{Target: target, Min: min, Max: max, size: initial}
}

func (s *Sizer) Size() int { return s.size }

// Rate is the current estimate in rows per second (0 if unknown).
func (s *Sizer) Rate() float64 {
	if s.t <= 0 {
		return 0
	}
	return s.n / s.t
}

// Observe records that a chunk of rows took d on the slowest node.
func (s *Sizer) Observe(rows int64, d time.Duration) {
	if s.Target <= 0 || d <= 0 {
		return
	}
	s.n = s.n*sizerWeight + float64(rows)
	s.t = s.t*sizerWeight + d.Seconds()
}

// Adjust sets the size for the next batch from the observed rate.
func (s *Sizer) Adjust() int {
	r := s.Rate()
	if s.Target <= 0 || r <= 0 {
		return s.size
	}
	want := int(r * s.Target.Seconds())
	want = min(want, 2*s.size, s.Max)
	s.size = max(want, s.Min)
	return s.size
}
