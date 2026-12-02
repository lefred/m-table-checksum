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
	"encoding/json"
	"os"
	"strings"
	"testing"

	"m-table-checksum/internal/node"
)

func TestGuard(t *testing.T) {
	dir := t.TempDir()
	g, err := newGuard(dir, "db1:3306")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := newGuard(dir, "db1:3306"); err == nil || !strings.Contains(err.Error(), "another m-table-checksum run") {
		t.Errorf("second run on the same source: %v", err)
	}
	other, err := newGuard(dir, "db9:3306")
	if err != nil {
		t.Errorf("another source must not be blocked: %v", err)
	}
	other.close()

	if err := g.mark("db1:3306", []*node.Node{{Addr: "r1:3306"}, {Addr: "r2:3306"}}); err != nil {
		t.Fatal(err)
	}
	var m syncMarker
	b, _ := os.ReadFile(g.markPath)
	if json.Unmarshal(b, &m) != nil || m.PID != os.Getpid() || len(m.Replicas) != 2 {
		t.Errorf("marker: %s", b)
	}
	if err := g.unmark(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(g.markPath); err == nil {
		t.Error("marker not removed")
	}
	g.close()
	g2, err := newGuard(dir, "db1:3306")
	if err != nil {
		t.Errorf("the lock must be free once the run is over: %v", err)
	}
	g2.close()
	var nilG *guard
	if nilG.mark("x", nil) != nil || nilG.unmark() != nil {
		t.Error("a nil guard is a no-op")
	}
	nilG.close()
}
