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

package snapshot

import "testing"

func TestMariaPos(t *testing.T) {
	p := parseMariaPos(" 2-1-7,0-1-100, 1-3-5 ,junk")
	if len(p) != 3 || p[0] != (mgtid{1, 100}) || p[1] != (mgtid{3, 5}) || p[2] != (mgtid{1, 7}) {
		t.Fatalf("parse: %v", p)
	}
	if got := p.String(); got != "0-1-100,1-3-5,2-1-7" {
		t.Errorf("String: %s", got)
	}
	if m := gtidInfo.FindStringSubmatch("BEGIN GTID 1-1-2 cid=12"); m == nil || m[1] != "1" || m[3] != "2" {
		t.Errorf("gtid info: %v", m)
	}
}
