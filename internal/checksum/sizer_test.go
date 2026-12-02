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
	"testing"
	"time"
)

func TestSizerFixed(t *testing.T) {
	s := NewSizer(1000, 100000, 0)
	s.Observe(1000, time.Millisecond)
	if got := s.Adjust(); got != 1000 {
		t.Fatalf("fixed size changed to %d", got)
	}
}

func TestSizerGrowsAtMostDoublePerBatch(t *testing.T) {
	s := NewSizer(1000, 1_000_000, 500*time.Millisecond)
	// 1000 rows in 1ms: 1M rows/s, the target would be 500k rows
	for i := 0; i < 16; i++ {
		s.Observe(1000, time.Millisecond)
	}
	if got := s.Adjust(); got != 2000 {
		t.Fatalf("first adjust = %d, want 2000", got)
	}
	for b := 0; b < 20; b++ {
		for i := 0; i < 16; i++ {
			s.Observe(int64(s.Size()), time.Duration(float64(s.Size())/1e6*float64(time.Second)))
		}
		s.Adjust()
	}
	if got := s.Size(); got < 495000 || got > 500000 {
		t.Fatalf("converged to %d, want 500000", got)
	}
}

func TestSizerCapsAndShrinks(t *testing.T) {
	s := NewSizer(10000, 15000, 500*time.Millisecond)
	for i := 0; i < 16; i++ {
		s.Observe(10000, time.Millisecond)
	}
	if got := s.Adjust(); got != 15000 {
		t.Fatalf("capped size = %d, want 15000", got)
	}
	// now very slow: 15000 rows in 15s = 1000 rows/s -> 500 rows
	for i := 0; i < 40; i++ {
		s.Observe(15000, 15*time.Second)
	}
	if got := s.Adjust(); got < 500 || got > 520 {
		t.Fatalf("shrunk size = %d, want ~500", got)
	}
	// slower than Min allows
	for i := 0; i < 40; i++ {
		s.Observe(10, 10*time.Second)
	}
	if got := s.Adjust(); got != 100 {
		t.Fatalf("min size = %d, want 100", got)
	}
}
