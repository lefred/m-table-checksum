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
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"m-table-checksum/internal/checksum"
	"m-table-checksum/internal/node"
	"m-table-checksum/internal/snapshot"
)

// Parallel checking (--parallel N): up to N workers check one table, each
// with its own sync point and snapshot connections. They take batches of
// chunks from a shared cursor. A chunk's boundaries can come from any
// snapshot (they only partition the key space); what matters is that each
// chunk is checksummed on every node inside one worker's synchronised
// snapshots. Sync points are taken one at a time (ck.syncMu): each one stops
// and restarts the replica appliers, which must not interleave, and leaves
// the other workers' open snapshots untouched.

// errPause ends a segment because of load protection (see throttle.go).
var errPause = errors.New("paused")

// tableRun is what the workers checking one table share.
type tableRun struct {
	t   *checksum.Table
	res *result

	mu        sync.Mutex
	lo        checksum.Bound // lower bound of the next chunk to hand out
	next      int            // number of the last chunk handed out
	exhausted bool           // the last (open-ended) chunk was handed out

	// Chunks complete out of order. The watermark is the contiguous prefix of
	// completed chunks; checkpoints only record that prefix (and its suspects),
	// so a resumed run redoes chunks completed beyond it.
	wm      int
	wmLo    checksum.Bound
	wmRows  int64
	pending map[int]chunkDone

	main *slot // the slot checking this table

	started   time.Time // for the fallback rate estimate (fixed chunk size)
	startRows int64
	completed int // chunks completed by this run (not restored ones)
	spawned   atomic.Bool
}

// Extra workers only pay off when the rest of the table takes much longer
// than the sync points they add: they are taken one at a time, and on
// MariaDB each one reconnects the replicas (about 1.5s each in the lab under
// load, as replicas also catch up on what the previous stop delayed).
const (
	parallelMinRemaining = 10 * time.Second
	parallelSyncFactor   = 10
)

type chunkDone struct {
	hi   checksum.Bound
	rows int64
}

func newTableRun(t *checksum.Table, res *result, lo checksum.Bound) *tableRun {
	return &tableRun{t: t, res: res, lo: lo, next: res.chunks,
		wm: res.chunks, wmLo: lo, wmRows: res.rows, pending: map[int]chunkDone{},
		started: time.Now(), startRows: res.rows}
}

func (tr *tableRun) isExhausted() bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return tr.exhausted
}

// dispense hands out the next batch of chunks, with boundaries read on q.
func (tr *tableRun) dispense(ctx context.Context, q node.Querier, batch int) ([]checksum.Chunk, error) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	var chunks []checksum.Chunk
	for len(chunks) < batch && !tr.exhausted {
		c := checksum.Chunk{N: tr.next + 1, Lo: tr.lo}
		if tr.t.Key != nil {
			hi, err := tr.t.NextBoundary(ctx, q, tr.lo, tr.res.sizer.Size())
			if err != nil {
				return nil, err
			}
			c.Hi = hi
		}
		tr.exhausted = c.Hi == nil
		chunks = append(chunks, c)
		tr.lo, tr.next = c.Hi, c.N
	}
	return chunks, nil
}

// remaining estimates the time the rest of the table takes one worker, from
// the table's row estimate and the measured rate: the adaptive sizer's (per
// chunk, slowest node, sync points excluded), else rows per wall time. 0 when
// unknown, or after fewer than two chunks (the first ones are noisy).
func (tr *tableRun) remaining() time.Duration {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	left := tr.t.EstRows - tr.res.rows
	if tr.exhausted || tr.completed < 2 || left <= 0 {
		return 0
	}
	rate := tr.res.sizer.Rate()
	if rate <= 0 {
		done, el := tr.res.rows-tr.startRows, time.Since(tr.started).Seconds()
		if done <= 0 || el <= 0 {
			return 0
		}
		rate = float64(done) / el
	}
	return time.Duration(float64(left) / rate * float64(time.Second))
}

func (tr *tableRun) account(ck *checker, snap *snapshot.Snapshot, fresh bool) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	ck.account(tr.res, snap, fresh)
}

// complete records a checksummed batch, adapts the chunk size and writes a
// checkpoint of the completed prefix.
func (tr *tableRun) complete(ck *checker, chunks []checksum.Chunk, sums [][]checksum.Sum, durs [][]time.Duration, suspects []*suspect) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	res, t := tr.res, tr.t
	if t.Key != nil {
		for j, c := range chunks {
			if c.Hi == nil {
				continue // the open-ended last chunk holds only the remainder
			}
			var rows int64
			var d time.Duration
			for i := range sums {
				rows, d = max(rows, sums[i][j].Count), max(d, durs[i][j])
			}
			res.sizer.Observe(rows, d)
		}
		if old := res.sizer.Size(); res.sizer.Adjust() != old {
			ck.logf("%s: chunk size %d -> %d (%.0f rows/s on the slowest node)", t.FullName(), old, res.sizer.Size(), res.sizer.Rate())
		}
	}
	tr.completed += len(chunks)
	for j, c := range chunks {
		res.chunks++
		res.rows += sums[0][j].Count
		tr.pending[c.N] = chunkDone{c.Hi, sums[0][j].Count}
	}
	res.suspects = append(res.suspects, suspects...)
	for {
		d, ok := tr.pending[tr.wm+1]
		if !ok {
			break
		}
		delete(tr.pending, tr.wm+1)
		tr.wm++
		tr.wmLo, tr.wmRows = d.hi, tr.wmRows+d.rows
	}

	if ck.state == nil {
		return
	}
	view := *res
	view.chunks, view.rows, view.suspects = tr.wm, tr.wmRows, nil
	for _, s := range res.suspects {
		if s.chunk.N <= tr.wm {
			view.suspects = append(view.suspects, s)
		}
	}
	ck.checkpoint(t, tr.wmLo, &view, tr.exhausted && tr.wm == tr.next)
}

// checkChunks checks every remaining chunk of a table: its own slot first,
// then idle slots once no table is waiting (big tables at the end of a run).
// Extra workers join only when the estimated rest of the table (TABLE_ROWS
// and the rate so far) takes at least parallelMinRemaining and
// parallelSyncFactor times the sync points they may add: a small table
// costs a single sync point, as with --parallel 1.
func (ck *checker) checkChunks(ctx context.Context, tr *tableRun) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		wg     sync.WaitGroup
		emu    sync.Mutex
		first  error
		gmu    sync.Mutex
		extras int
	)
	var start func(sl *slot, extra bool)
	// grow borrows the idle slots, as long as the table is worth it.
	grow := func() {
		gmu.Lock()
		defer gmu.Unlock()
		for extras < ck.cfg.parallel-1 && !tr.isExhausted() {
			select {
			case sl := <-ck.pool:
				extras++
				tr.spawned.Store(true)
				start(sl, true)
			default:
				return
			}
		}
	}
	start = func(sl *slot, extra bool) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if extra {
				defer func() { ck.pool <- sl }()
			}
			if err := ck.worker(ctx, tr, sl, extra, grow); err != nil {
				emu.Lock()
				if first == nil || errors.Is(first, context.Canceled) {
					first = err
				}
				emu.Unlock()
				cancel()
			}
		}()
	}
	start(tr.main, false)
	wg.Wait()
	// a deterministic report whatever the completion order
	sort.SliceStable(tr.res.suspects, func(i, j int) bool {
		a, b := tr.res.suspects[i], tr.res.suspects[j]
		return a.chunk.N < b.chunk.N || a.chunk.N == b.chunk.N && a.replica < b.replica
	})
	return first
}

// worker checks chunks of tr with slot sl, on the slot's kept sync point
// while it is young enough, else on a new one. The table's own slot keeps
// its sync point for its next tables. A borrowed (extra) slot closes it when
// done: then only the table's own slot holds a snapshot that read the table,
// and that one is released before confirmation and DDL retries.
func (ck *checker) worker(ctx context.Context, tr *tableRun, sl *slot, extra bool, grow func()) error {
	name := tr.t.FullName()
	if ck.cfg.parallel > 1 {
		name = fmt.Sprintf("%s [w%d]", name, sl.id)
	}
	for !tr.isExhausted() && ctx.Err() == nil {
		if err := ck.th.wait(ctx); err != nil {
			return err
		}
		snap := ck.fresh(sl)
		isNew := snap == nil
		if isNew {
			var err error
			if snap, err = ck.takeSnapshot(ctx, tr.t, tr.isExhausted); err != nil || snap == nil {
				return err // nil: the table ran out of chunks while waiting for a turn
			}
			ck.logf("%s: sync point at GTID %s (exact=%v)", name, snap.GTID, snap.Exact)
			for _, n := range snap.Notes {
				ck.logf("%s: %s", name, n)
			}
		} else {
			ck.logf("%s: reusing the sync point at GTID %s (%s old)", name, snap.GTID, time.Since(snap.Taken).Round(time.Millisecond))
		}
		tr.account(ck, snap, isNew)
		err := ck.segment(ctx, tr, snap, grow, isNew)
		switch {
		case errors.Is(err, errPause):
			// release the sync point before waiting: no metadata locks or old
			// snapshot held through a pause
			ck.logf("%s: pausing, sync point released", name)
			if extra {
				snap.Close()
				if sl.shared == snap {
					sl.shared = nil
				}
			} else {
				ck.drop(sl)
			}
		case err != nil:
			snap.Close() // its connections may be unusable
			if sl.shared == snap {
				sl.shared = nil
			}
			return err
		case extra:
			snap.Close()
			if sl.shared == snap {
				sl.shared = nil
			}
		default:
			ck.keep(sl, snap)
		}
	}
	return ctx.Err()
}

// segment checksums batches inside one sync point until the table has no
// chunk left or the snapshot gets too old. A fresh sync point does at least
// one batch: syncing the replicas can take longer than --max-snapshot-age,
// and the table must still make progress. A reused one stops at the age.
func (ck *checker) segment(ctx context.Context, tr *tableRun, snap *snapshot.Snapshot, grow func(), fresh bool) error {
	t := tr.t
	nodes := append([]*node.Node{ck.src}, ck.reps...)
	for first := fresh; first || time.Since(snap.Taken) < ck.cfg.maxSnapAge; first = false {
		// 0. load protection: stop this segment if work must pause. Not
		// before the first batch of a new sync point: the lag right after it
		// is the tool's own, and pausing would only waste the sync point.
		if !first {
			if reason, err := ck.th.check(ctx); err != nil {
				return err
			} else if reason != "" {
				return errPause
			}
		}

		// 1. the next batch, boundaries read on this worker's source snapshot.
		// Once several workers share the table, one chunk at a time: adaptive
		// chunks quickly get large, and a whole batch could hold the rest of
		// the table.
		unit := ck.cfg.batch
		if tr.spawned.Load() {
			unit = 1
		}
		chunks, err := tr.dispense(ctx, snap.Conns[0], unit)
		if err != nil || len(chunks) == 0 {
			return err
		}

		// 2. checksum the batch on every node in parallel
		sums := make([][]checksum.Sum, len(nodes))
		durs := make([][]time.Duration, len(nodes))
		errs := make([]error, len(nodes))
		var wg sync.WaitGroup
		for i := range nodes {
			wg.Add(1)
			go func() {
				defer wg.Done()
				sums[i] = make([]checksum.Sum, len(chunks))
				durs[i] = make([]time.Duration, len(chunks))
				for j, c := range chunks {
					t0 := time.Now()
					if sums[i][j], errs[i] = t.Checksum(ctx, snap.Conns[i], c, ck.cfg.ck); errs[i] != nil {
						errs[i] = fmt.Errorf("%s: %w", nodes[i], errs[i])
						return
					}
					durs[i][j] = time.Since(t0)
				}
			}()
		}
		wg.Wait()
		if err := errors.Join(errs...); err != nil {
			return err
		}

		// 3. compare, drill down into mismatches inside the same snapshots
		var suspects []*suspect
		for j, c := range chunks {
			for r := range ck.reps {
				a, b := sums[0][j], sums[r+1][j]
				if a == b {
					continue
				}
				s := &suspect{chunk: c, replica: r, src: a, rep: b, seen: 1}
				if s.rows, err = ck.rowDiff(ctx, t, c, snap, r); err != nil {
					return err
				}
				if err = ck.fixFor(ctx, t, snap, s); err != nil {
					return err
				}
				suspects = append(suspects, s)
			}
		}

		// 4. record, adapt the chunk size, checkpoint
		tr.complete(ck, chunks, sums, durs, suspects)
		if tr.isExhausted() {
			return nil
		}
		// 5. no table waiting for a slot: let idle slots help if the rest of
		// this table is worth the sync points they may add
		if ck.cfg.parallel > 1 && ck.queueDone.Load() && len(ck.pool) > 0 {
			// not under syncMu: another worker may be holding it for a while
			cost := time.Duration(ck.syncCost.Load()) * time.Duration(ck.cfg.parallel-1)
			if rem := tr.remaining(); rem >= max(parallelMinRemaining, parallelSyncFactor*cost) {
				ck.logf("%s: about %s left for one worker, %d idle slot(s) join", t.FullName(), rem.Round(time.Second), len(ck.pool))
				grow()
			}
		}
	}
	return nil
}
