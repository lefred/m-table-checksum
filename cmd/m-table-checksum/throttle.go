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
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"m-table-checksum/internal/node"
)

// Load protection, as in pt-table-checksum: before each batch of chunks and
// before each sync point, work pauses while a replica lags more than
// --max-lag (or does not replicate), while a status variable of any node is
// above --max-load, or while --pause-file exists. --critical-load aborts the
// run. A paused worker releases its sync point first, so that a long pause
// holds neither metadata locks nor an old snapshot.

type loadLimit struct {
	name string // lower case
	max  int64
}

// parseLoad parses "Threads_running=25,Threads_connected=500" (":" works too).
func parseLoad(s string) ([]loadLimit, error) {
	var out []loadLimit
	for _, part := range strings.Split(s, ",") {
		if part = strings.TrimSpace(part); part == "" {
			continue
		}
		i := strings.IndexAny(part, "=:")
		if i <= 0 {
			return nil, fmt.Errorf("%q: want VARIABLE=VALUE", part)
		}
		v, err := strconv.ParseInt(strings.TrimSpace(part[i+1:]), 10, 64)
		if err != nil || v < 1 {
			return nil, fmt.Errorf("%q: want a positive integer", part)
		}
		out = append(out, loadLimit{strings.ToLower(strings.TrimSpace(part[:i])), v})
	}
	return out, nil
}

func limitNames(ls ...[]loadLimit) []string {
	seen := map[string]bool{}
	var out []string
	for _, l := range ls {
		for _, x := range l {
			if !seen[x.name] {
				seen[x.name] = true
				out = append(out, x.name)
			}
		}
	}
	return out
}

type throttle struct {
	ck        *checker
	maxLag    time.Duration // 0: off
	maxLoad   []loadLimit
	critLoad  []loadLimit
	pauseFile string

	mu      sync.Mutex
	checked time.Time     // last load/lag check, cached for throttleCache
	reason  string        // "" when work may go on
	total   time.Duration // time spent paused
}

const (
	throttleCache = time.Second // between two checks of lag and load
	throttleSleep = time.Second // between two checks while paused
	pauseLogEvery = 30 * time.Second
)

var errCritical = errors.New("critical load")

func newThrottle(ctx context.Context, ck *checker) (*throttle, error) {
	th := &throttle{ck: ck, maxLag: ck.cfg.maxLag, pauseFile: ck.cfg.pauseFile}
	var err error
	if th.maxLoad, err = parseLoad(ck.cfg.maxLoad); err != nil {
		return nil, fmt.Errorf("--max-load: %w", err)
	}
	if th.critLoad, err = parseLoad(ck.cfg.critLoad); err != nil {
		return nil, fmt.Errorf("--critical-load: %w", err)
	}
	// Like pt-table-checksum: a --max-load the server is already above would
	// pause the run forever, so the limit becomes 20% above the current value.
	names := limitNames(th.maxLoad)
	for _, n := range ck.nodes() {
		st, err := n.GlobalStatus(ctx, names)
		if err != nil {
			return nil, err
		}
		for i, l := range th.maxLoad {
			if v := st[l.name]; v >= l.max {
				th.maxLoad[i].max = v + v/5 + 1
				ck.warnf("%s: %s is %d, at or above --max-load %d: using %d", n, l.name, v, l.max, th.maxLoad[i].max)
			}
		}
	}
	return th, nil
}

// check returns why work should pause now ("" to go on), or an error wrapping
// errCritical. Lag and load are read at most once per throttleCache.
func (th *throttle) check(ctx context.Context) (string, error) {
	if th == nil {
		return "", nil
	}
	if th.pauseFile != "" {
		if _, err := os.Stat(th.pauseFile); err == nil {
			return "pause file " + th.pauseFile + " exists", nil
		}
	}
	th.mu.Lock()
	defer th.mu.Unlock()
	if time.Since(th.checked) < throttleCache {
		return th.reason, nil
	}
	reason, err := th.measure(ctx)
	if err != nil {
		return "", err
	}
	th.checked, th.reason = time.Now(), reason
	return reason, nil
}

func (th *throttle) measure(ctx context.Context) (string, error) {
	ck := th.ck
	if names := limitNames(th.maxLoad, th.critLoad); len(names) > 0 {
		for _, n := range ck.nodes() {
			st, err := n.GlobalStatus(ctx, names)
			if err != nil {
				return "", err
			}
			for _, l := range th.critLoad {
				if v := st[l.name]; v > l.max {
					err := fmt.Errorf("%w on %s: %s=%d > %d (--critical-load)", errCritical, n, l.name, v, l.max)
					ck.abort(err)
					return "", err
				}
			}
			for _, l := range th.maxLoad {
				if v := st[l.name]; v > l.max {
					return fmt.Sprintf("load on %s: %s=%d > %d", n, l.name, v, l.max), nil
				}
			}
		}
	}
	if th.maxLag > 0 {
		// Under syncMu: no sync point in progress, so a stopped applier is
		// not one of ours.
		ck.syncMu.Lock()
		defer ck.syncMu.Unlock()
		for _, r := range ck.reps {
			st, err := r.ReplicaStatus(ctx, r.DB)
			if err != nil {
				return "", err
			}
			lag, ok := node.Lag(st)
			switch {
			case !ok && node.SQLRunning(st) == "Yes" && node.IORunning(st) == "Connecting":
				// reconnecting (on MariaDB, every sync point reconnects the
				// replicas): lag unknown for a moment, not stopped
			case !ok:
				return fmt.Sprintf("replication not running on %s", r), nil
			case lag > th.maxLag:
				return fmt.Sprintf("%s lags %s > %s", r, lag, th.maxLag), nil
			}
		}
	}
	return "", nil
}

// wait blocks while check says to pause. Pauses are reported on stderr.
func (th *throttle) wait(ctx context.Context) error {
	var since, logged time.Time
	var last string
	for {
		reason, err := th.check(ctx)
		if err != nil {
			return err
		}
		if reason == "" {
			if !since.IsZero() {
				d := time.Since(since)
				th.mu.Lock()
				th.total += d
				th.mu.Unlock()
				th.ck.logf("resuming after a pause of %s", d.Round(time.Millisecond))
			}
			return nil
		}
		now := time.Now()
		if since.IsZero() {
			since = now
		}
		if reason != last || now.Sub(logged) >= pauseLogEvery {
			fmt.Fprintf(os.Stderr, "# paused: %s\n", reason)
			logged, last = now, reason
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(throttleSleep):
		}
	}
}

func (th *throttle) paused() time.Duration {
	if th == nil {
		return 0
	}
	th.mu.Lock()
	defer th.mu.Unlock()
	return th.total
}
