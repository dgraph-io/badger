/*
 * SPDX-FileCopyrightText: © 2017-2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package badger

import (
	"bytes"
	"errors"
	"runtime/pprof"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dgraph-io/badger/v4/table"
	"github.com/dgraph-io/badger/v4/y"
)

// endsSoon fails the test if f hangs.
func endsSoon(t *testing.T, f func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- f() }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("deadlock")
	}
}

func managedOptions(dir string) Options {
	opt := getTestOptions(dir).WithNumCompactors(0).WithNumVersionsToKeep(1).WithValueThreshold(1 << 10)
	opt.managedTxns = true
	return opt
}

func getAt(db *DB, key string, ts uint64) error {
	txn := db.NewTransactionAt(ts, false)
	defer txn.Discard()
	_, err := txn.Get([]byte(key))
	return err
}

// breakBlock damages the only block of a table: the length of its checksum, at its end.
func breakBlock(t *table.Table) {
	// The file has the block, the index, its length, a checksum and its length.
	end := len(t.Data) - 4
	end -= int(y.BytesToU32(t.Data[end:])) + 4
	end -= int(y.BytesToU32(t.Data[end:]))
	copy(t.Data[end-4:end], []byte{0xff, 0xff, 0xff, 0xff})
}

// A compaction must keep a delete marker while an older version of its key could be found without it.
func TestCompactionKeepsNeededDeleteMarker(t *testing.T) {
	marker := keyValVersion{"foo", "", 3, bitDelete}
	older := []keyValVersion{{"foo", "old", 1, 0}}
	markerBelow := func(db *DB) {
		createAndOpen(db, []keyValVersion{{"a", "v", 2, 0}}, 5)
		createAndOpen(db, []keyValVersion{{"a", "v", 1, 0}, marker}, 6)
	}

	// Each case adds its tables, the ones to compact first, and compacts the first table of level
	// from, with all of level to.
	tests := []struct {
		name     string
		from, to int
		setup    func(db *DB)
		dropped  bool
	}{
		{"no older version", 5, 6, markerBelow, true},
		{"both in the upper tables", 5, 6, func(db *DB) {
			createAndOpen(db, append([]keyValVersion{marker}, older...), 5)
		}, true},
		{"in a memtable", 5, 6, func(db *DB) {
			markerBelow(db)
			require.NoError(t, db.mt.Put(y.KeyWithTs([]byte("foo"), 1), y.ValueStruct{Value: []byte("old")}))
		}, false},
		{"in a level above", 5, 6, func(db *DB) {
			markerBelow(db)
			createAndOpen(db, older, 0)
		}, false},
		{"in another table of the same level", 5, 6, func(db *DB) {
			markerBelow(db)
			createAndOpen(db, older, 5)
		}, false},
		{"in an L0 table that L0->L0 skips", 0, 0, func(db *DB) {
			createAndOpen(db, []keyValVersion{marker}, 0)
			createAndOpen(db, older, 0)
		}, false},
		{"in a table that can't be read", 5, 6, func(db *DB) {
			markerBelow(db)
			createAndOpen(db, older, 0)
			breakBlock(db.lc.levels[0].tables[0])
		}, false},
		// A read between replaceTables and deleteTables would find the old version.
		{"in the upper table, above the marker", 5, 6, func(db *DB) {
			createAndOpen(db, older, 5)
			createAndOpen(db, []keyValVersion{marker}, 6)
		}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			opt := managedOptions("")
			runBadgerTest(t, &opt, func(t *testing.T, db *DB) {
				tc.setup(db)
				db.SetDiscardTs(10)

				cd := compactDef{
					thisLevel: db.lc.levels[tc.from],
					nextLevel: db.lc.levels[tc.to],
					top:       db.lc.levels[tc.from].tables[:1:1],
					t:         db.lc.levelTargets(),
				}
				if tc.from != tc.to {
					cd.bot = db.lc.levels[tc.to].tables
				}
				cd.t.baseLevel = tc.to
				require.NoError(t, db.lc.runCompactDef(-1, tc.from, cd))
				require.EqualValues(t, 1, db.lc.discards.Load())

				require.ErrorIs(t, getAt(db, "foo", 10), ErrKeyNotFound)
				vs, err := db.get(y.KeyWithTs([]byte("foo"), 10))
				require.NoError(t, err)
				require.Equal(t, tc.dropped, vs.Version == 0, "the marker is gone")
			})
		})
	}
}

// readWaitsForLevel tells if the read of TestReadDuringCompactions waits for the lock of a level.
func readWaitsForLevel() bool {
	var stacks strings.Builder
	_ = pprof.Lookup("goroutine").WriteTo(&stacks, 2)
	return slices.ContainsFunc(strings.Split(stacks.String(), "\n\n"), func(stack string) bool {
		return strings.Contains(stack, "sync.(*RWMutex).RLock") &&
			strings.Contains(stack, "(*levelHandler)") && strings.Contains(stack, "TestReadDuringCompactions")
	})
}

// A read finds the old version in L0 and waits at L3. Before it gets to L6, compactions have moved
// the version down and dropped it with its delete marker.
func TestReadDuringCompactions(t *testing.T) {
	reads := map[string]func(db *DB) error{
		"Get": func(db *DB) error { return getAt(db, "foo", 10) },
		"iterator": func(db *DB) error {
			txn := db.NewTransactionAt(10, false)
			defer txn.Discard()
			it := txn.NewIterator(DefaultIteratorOptions)
			defer it.Close()
			if it.Rewind(); it.Valid() {
				return nil
			}
			return ErrKeyNotFound
		},
	}
	for name, read := range reads {
		t.Run(name, func(t *testing.T) {
			opt := managedOptions("")
			runBadgerTest(t, &opt, func(t *testing.T, db *DB) {
				createAndOpen(db, []keyValVersion{{"foo", "old", 1, 0}}, 0)
				createAndOpen(db, []keyValVersion{{"foo", "", 3, bitDelete}}, 6)
				l0, l3, l6 := db.lc.levels[0], db.lc.levels[3], db.lc.levels[6]

				l3.Lock()
				got := make(chan error, 1)
				go func() { got <- read(db) }()
				// Not require: the database can't close while l3 is locked.
				assert.Eventually(t, readWaitsForLevel, 10*time.Second, time.Millisecond)
				db.lc.discards.Add(1)
				err := errors.Join(l6.replaceTables(l6.tables, nil), l0.deleteTables(l0.tables))
				l3.Unlock()

				require.NoError(t, err)
				require.ErrorIs(t, <-got, ErrKeyNotFound)
			})
		})
	}
}

// DropPrefix holds db.lock while it compacts, and while it waits for the compactors to stop.
func TestDropPrefixWithDeleteMarkers(t *testing.T) {
	opt := managedOptions("")
	runBadgerTest(t, &opt, func(t *testing.T, db *DB) {
		for _, level := range []int{6, 0} {
			createAndOpen(db, []keyValVersion{{"drop", "v", 1, 0}, {"foo", "", 3, bitDelete}}, level)
		}
		db.SetDiscardTs(10)
		endsSoon(t, func() error { return db.DropPrefix([]byte("drop")) })
		require.ErrorIs(t, getAt(db, "drop", 10), ErrKeyNotFound)
		require.ErrorIs(t, getAt(db, "foo", 10), ErrKeyNotFound)
	})
}

// Close compacts L0 when the memtable is already gone.
func TestCloseWithDeleteMarkers(t *testing.T) {
	db, err := Open(managedOptions(t.TempDir()).WithCompactL0OnClose(true))
	require.NoError(t, err)
	createAndOpen(db, []keyValVersion{{"foo", "", 3, bitDelete}}, 0)
	db.SetDiscardTs(10)
	endsSoon(t, db.Close)
}

// A key is deleted around the GC of the value log file that has its value. Whenever the delete marker
// is compacted, the key must stay deleted.
func TestVlogGCKeepsKeysDeleted(t *testing.T) {
	for _, when := range []string{
		"deleted before", "deleted and compacted before", "deleted meanwhile", "deleted and compacted meanwhile",
	} {
		t.Run(when, func(t *testing.T) {
			dir, value := t.TempDir(), bytes.Repeat([]byte("x"), 4<<10)
			db, err := Open(managedOptions(dir).WithCompactL0OnClose(true))
			require.NoError(t, err)
			write := func(ts uint64, f func(txn *Txn) error) {
				txn := db.NewTransactionAt(ts, true)
				require.NoError(t, f(txn))
				require.NoError(t, txn.CommitAt(ts, nil))
			}
			write(100, func(txn *Txn) error {
				require.NoError(t, txn.Set([]byte("foo"), value))
				return txn.Set([]byte("kept"), value)
			})
			require.NoError(t, db.Close())

			// The values are now in an old value log file, and their pointers are in the last level.
			db, err = Open(managedOptions(dir))
			require.NoError(t, err)
			defer func() { require.NoError(t, db.Close()) }()

			flush := func() {
				db.lock.Lock()
				old := db.mt
				db.mt, err = db.newMemTable()
				db.lock.Unlock()
				require.NoError(t, err)
				require.NoError(t, db.handleMemTableFlush(old, nil))
				old.DecrRef()
			}
			compact := func() {
				l0, l6 := db.lc.levels[0], db.lc.levels[6]
				require.NoError(t, db.lc.runCompactDef(-1, 0, compactDef{
					thisLevel: l0, nextLevel: l6, top: l0.tables, bot: l6.tables, t: db.lc.levelTargets(),
				}))
			}
			remove := func(compacted bool) {
				write(101, func(txn *Txn) error { return txn.Delete([]byte("foo")) })
				db.SetDiscardTs(200)
				flush()
				if compacted {
					compact()
				}
			}
			check := func() {
				require.ErrorIs(t, getAt(db, "foo", 200), ErrKeyNotFound)
				require.NoError(t, getAt(db, "kept", 200))
			}

			del := func() { remove(strings.Contains(when, "compacted")) }
			if strings.HasSuffix(when, "meanwhile") {
				db.vlogGCPauseHook = del
			} else {
				del()
			}
			require.NoError(t, db.vlog.rewrite(db.vlog.filesMap[db.vlog.sortedFids()[0]]))
			check()
			compact() // without the old version, if GC wrote it back: that is still in the memtable
			check()
			flush()
			compact()
			check()

			// Once the old version is gone, the next compaction drops the marker.
			write(201, func(txn *Txn) error { return txn.Set([]byte("other"), nil) })
			flush()
			compact()
			check()
			vs, err := db.get(y.KeyWithTs([]byte("foo"), 200))
			require.NoError(t, err)
			require.Zero(t, vs.Version)
		})
	}
}
