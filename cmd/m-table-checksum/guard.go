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
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"m-table-checksum/internal/node"
	"m-table-checksum/internal/snapshot"
)

// guard protects a topology across runs (--state-dir):
//
//   - <source>.lock is held for the whole run, so two runs never stop and
//     start the same replicas at the same time.
//   - <source>.sync is written before each sync point, naming the replicas it
//     is about to stop, and removed once they replicate again. If the tool
//     dies in between (SIGKILL, crash), the next run finds it and restarts
//     those replicas: the lock proves its owner is gone.
type guard struct {
	lockPath, markPath string
	lock               *os.File
}

type syncMarker struct {
	PID      int       `json:"pid"`
	Since    time.Time `json:"since"`
	Source   string    `json:"source"`
	Replicas []string  `json:"replicas"`
}

func defaultStateDir() string {
	if d := os.Getenv("XDG_STATE_HOME"); d != "" {
		return filepath.Join(d, "m-table-checksum")
	}
	if h, err := os.UserHomeDir(); err == nil {
		return filepath.Join(h, ".local", "state", "m-table-checksum")
	}
	return filepath.Join(os.TempDir(), "m-table-checksum")
}

func newGuard(dir, source string) (*guard, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("--state-dir: %w", err)
	}
	base := filepath.Join(dir, strings.NewReplacer("/", "_", ":", "_", "\\", "_").Replace(source))
	g := &guard{lockPath: base + ".lock", markPath: base + ".sync"}
	f, err := os.OpenFile(g.lockPath, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	if err := lockFile(f); err != nil {
		b, _ := os.ReadFile(g.lockPath)
		f.Close()
		return nil, fmt.Errorf("another m-table-checksum run is using %s (pid %s, lock %s): two runs would stop and start the same replicas",
			source, strings.TrimSpace(string(b)), g.lockPath)
	}
	_ = f.Truncate(0)
	_, _ = f.WriteAt([]byte(fmt.Sprintf("%d\n", os.Getpid())), 0)
	g.lock = f
	return g, nil
}

func (g *guard) close() {
	if g != nil && g.lock != nil {
		_ = unlockFile(g.lock)
		g.lock.Close()
	}
}

// mark records the replicas a sync point is about to stop (atomically).
func (g *guard) mark(source string, reps []*node.Node) error {
	if g == nil {
		return nil
	}
	m := syncMarker{PID: os.Getpid(), Since: time.Now().UTC(), Source: source}
	for _, r := range reps {
		m.Replicas = append(m.Replicas, r.Addr)
	}
	b, _ := json.Marshal(m)
	tmp := g.markPath + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, g.markPath)
}

func (g *guard) unmark() error {
	if g == nil {
		return nil
	}
	if err := os.Remove(g.markPath); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// recover restarts the replicas an interrupted run left stopped. It runs
// before the preflight checks, which require replication to be running.
const recoverWait = 60 * time.Second

func waitReplicating(ctx context.Context, r *node.Node, max time.Duration) error {
	deadline := time.Now().Add(max)
	for {
		st, err := r.ReplicaStatus(ctx, r.DB)
		if err != nil {
			return err
		}
		if st != nil && node.SQLRunning(st) == "Yes" && node.IORunning(st) == "Yes" {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("replication is not running after %s (receiver %q, applier %q)", max, node.IORunning(st), node.SQLRunning(st))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func (ck *checker) recover(ctx context.Context) error {
	g := ck.guard
	b, err := os.ReadFile(g.markPath)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var m syncMarker
	if err := json.Unmarshal(b, &m); err != nil {
		ck.warnf("unreadable sync marker %s (%v), removed", g.markPath, err)
		return g.unmark()
	}
	open := map[string]*node.Node{}
	for _, r := range ck.reps {
		open[r.Addr] = r
	}
	var stopped []string
	for _, addr := range m.Replicas {
		r := open[addr]
		if r == nil { // not part of this run's topology any more
			if r, err = node.Open(ctx, addr, ck.cfg.repOpts()); err != nil {
				return fmt.Errorf("recovering %s (stopped by an interrupted run, pid %d, at %s): %w", addr, m.PID, m.Since.Format(time.RFC3339), err)
			}
			defer r.Close()
		}
		st, err := r.ReplicaStatus(ctx, r.DB)
		if err != nil {
			return err
		}
		if st == nil || node.SQLRunning(st) == "Yes" && node.IORunning(st) != "No" {
			continue
		}
		if !ck.cfg.recover {
			stopped = append(stopped, addr)
			continue
		}
		if err := snapshot.Restart(ctx, r); err != nil {
			return fmt.Errorf("restarting replication on %s (stopped by an interrupted run, pid %d): %w", addr, m.PID, err)
		}
		// until it replicates again: a replica registers in SHOW REPLICAS
		// (discovery) and passes the preflight checks only once connected
		if err := waitReplicating(ctx, r, recoverWait); err != nil {
			return fmt.Errorf("%s: restarted, but %w", addr, err)
		}
		ck.warnf("%s: restarted replication, left stopped by an interrupted run (pid %d, sync point at %s)", addr, m.PID, m.Since.Format(time.RFC3339))
	}
	if len(stopped) > 0 {
		return fmt.Errorf("an interrupted run (pid %d, %s) left replication stopped on %s: restart it, or run without --recover=false",
			m.PID, m.Since.Format(time.RFC3339), strings.Join(stopped, ", "))
	}
	return g.unmark()
}
