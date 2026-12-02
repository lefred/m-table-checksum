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
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestParseLoad(t *testing.T) {
	got, err := parseLoad(" Threads_running=25, Threads_connected:500 ")
	want := []loadLimit{{"threads_running", 25}, {"threads_connected", 500}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v %v", got, err)
	}
	if got, err := parseLoad(""); err != nil || got != nil {
		t.Errorf("empty: %v %v", got, err)
	}
	for _, bad := range []string{"Threads_running", "=5", "Threads_running=x", "Threads_running=0"} {
		if _, err := parseLoad(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestPauseFile(t *testing.T) {
	f := filepath.Join(t.TempDir(), "pause")
	th := &throttle{pauseFile: f}
	if r, err := th.check(context.Background()); r != "" || err != nil {
		t.Fatalf("no file: %q %v", r, err)
	}
	_ = os.WriteFile(f, nil, 0o600)
	if r, _ := th.check(context.Background()); !strings.Contains(r, "pause file") {
		t.Errorf("file present: %q", r)
	}
	var nilTh *throttle
	if r, err := nilTh.check(context.Background()); r != "" || err != nil || nilTh.paused() != 0 {
		t.Error("a nil throttle must never pause")
	}
}
