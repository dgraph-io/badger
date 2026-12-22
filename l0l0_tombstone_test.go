/*
 * SPDX-FileCopyrightText: © 2017-2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package badger

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// An L0->L0 compaction skips big L0 tables, and checks for older versions
// only in L1 and below. A tombstone it compacts can be dropped while an older
// version of the key still sits in a skipped, older L0 table.
func TestL0ToL0KeepsATombstoneOverASkippedOlderTable(t *testing.T) {
	opt := DefaultOptions("").WithNumCompactors(0).WithNumVersionsToKeep(1).
		WithMemTableSize(64 << 10).WithValueThreshold(1 << 10)
	opt.managedTxns = true
	runBadgerTest(t, &opt, func(t *testing.T, db *DB) {
		// The oldest L0 table: foo@1 plus padding, so it is "already big".
		big := []keyValVersion{{"foo", "old", 1, 0}}
		pad := strings.Repeat("p", 4<<10)
		for i := 0; i < 64; i++ {
			big = append(big, keyValVersion{key: fmt.Sprintf("pad%02d", i), val: pad, version: 1})
		}
		createAndOpen(db, big, 0)
		// Four small, newer L0 tables; one deletes foo.
		createAndOpen(db, []keyValVersion{{"foo", "", 5, bitDelete}}, 0)
		createAndOpen(db, []keyValVersion{{"x1", "v", 6, 0}}, 0)
		createAndOpen(db, []keyValVersion{{"x2", "v", 7, 0}}, 0)
		createAndOpen(db, []keyValVersion{{"x3", "v", 8, 0}}, 0)
		for _, tb := range db.lc.levels[0].tables {
			tb.CreatedAt = time.Now().Add(-time.Minute)
		}
		db.SetDiscardTs(10)

		requireGone := func(when string) {
			err := db.View(func(txn *Txn) error {
				_, err := txn.Get([]byte("foo"))
				return err
			})
			require.Equal(t, ErrKeyNotFound, err, "foo visible %s", when)
		}
		requireGone("before compaction")

		cd := compactDef{compactorId: 0, t: db.lc.levelTargets(), thisLevel: db.lc.levels[0]}
		require.True(t, db.lc.fillTablesL0ToL0(&cd), "L0->L0 not picked")
		t.Logf("picked %d of %d L0 tables (big table size %d, limit %d)",
			len(cd.top), len(db.lc.levels[0].tables), db.lc.levels[0].tables[0].Size(), 2*db.lc.levelTargets().fileSz[0])
		require.NoError(t, db.lc.runCompactDef(0, 0, cd))
		db.lc.cstatus.delete(cd)

		requireGone("after L0->L0 compaction")
	})
}
