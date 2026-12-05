/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package badger

import (
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dgraph-io/badger/v4/table"
	"github.com/dgraph-io/badger/v4/y"
)

func openSyncDirTestDB(t *testing.T) (*DB, string, string) {
	t.Helper()
	dir, valueDir := t.TempDir(), t.TempDir()
	opt := DefaultOptions(dir).WithValueDir(valueDir).WithSyncWrites(true).WithLogger(nil)
	db, err := Open(opt)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	return db, dir, valueDir
}

func withSyncHooks(t *testing.T, onDir func(string) error, onManifest func(*os.File) error) {
	t.Helper()
	origDir, origManifest := syncDirFunc, syncFunc
	t.Cleanup(func() {
		syncDirFunc, syncFunc = origDir, origManifest
	})
	if onDir != nil {
		syncDirFunc = onDir
	}
	if onManifest != nil {
		syncFunc = onManifest
	}
}

func TestAddLevel0TableSyncDir(t *testing.T) {
	newTable := func(t *testing.T, db *DB) *table.Table {
		t.Helper()
		builder := table.NewTableBuilder(buildTableOptions(db))
		defer builder.Close()
		builder.Add(y.KeyWithTs([]byte("k1"), 1), y.ValueStruct{Value: []byte("v1")}, 0)
		tbl, err := table.CreateTable(table.NewFilename(db.lc.reserveFileID(), db.opt.Dir), builder)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tbl.DecrRef() })
		return tbl
	}

	t.Run("SyncsDirBeforeManifest", func(t *testing.T) {
		var mu sync.Mutex
		var recording atomic.Bool
		var events []string
		origDir, origManifest := syncDirFunc, syncFunc
		withSyncHooks(t,
			func(d string) error {
				if recording.Load() {
					mu.Lock()
					events = append(events, "syncDir:"+d)
					mu.Unlock()
				}
				return origDir(d)
			},
			func(f *os.File) error {
				if recording.Load() {
					mu.Lock()
					events = append(events, "manifestSync")
					mu.Unlock()
				}
				return origManifest(f)
			},
		)

		db, dir, _ := openSyncDirTestDB(t)
		tbl := newTable(t, db)

		recording.Store(true)
		require.NoError(t, db.lc.addLevel0Table(tbl))
		recording.Store(false)

		mu.Lock()
		got := append([]string(nil), events...)
		mu.Unlock()

		syncDirIdx, manifestSyncIdx := -1, -1
		for i, ev := range got {
			if ev == "syncDir:"+dir && syncDirIdx == -1 {
				syncDirIdx = i
			}
			if ev == "manifestSync" && manifestSyncIdx == -1 {
				manifestSyncIdx = i
			}
		}
		require.NotEqual(t, -1, manifestSyncIdx, "expected MANIFEST fsync")
		require.NotEqual(t, -1, syncDirIdx, "expected syncDir(opt.Dir), got %v", got)
		require.Less(t, syncDirIdx, manifestSyncIdx, "syncDir must precede MANIFEST fsync, got %v", got)
	})

	t.Run("SyncDirError", func(t *testing.T) {
		injectedErr := errors.New("injected syncDir error")
		var armed, manifestSynced atomic.Bool
		origDir, origManifest := syncDirFunc, syncFunc
		withSyncHooks(t,
			func(d string) error {
				if armed.Load() {
					return injectedErr
				}
				return origDir(d)
			},
			func(f *os.File) error {
				if armed.Load() {
					manifestSynced.Store(true)
				}
				return origManifest(f)
			},
		)

		db, _, _ := openSyncDirTestDB(t)
		tbl := newTable(t, db)

		l0Before := db.lc.levels[0].numTables()
		armed.Store(true)
		defer armed.Store(false)

		require.ErrorIs(t, db.lc.addLevel0Table(tbl), injectedErr)
		require.False(t, manifestSynced.Load(), "MANIFEST syncFunc must not be called when syncDir fails")
		require.Equal(t, l0Before, db.lc.levels[0].numTables(), "table must not be added to L0")
	})
}

func TestCreateVlogFileSyncDir(t *testing.T) {
	t.Run("SyncsValueDirBeforePublication", func(t *testing.T) {
		var mu sync.Mutex
		var recording atomic.Bool
		var syncedDirs []string
		var publishedAtSync bool
		var db *DB
		var valueDir string
		var prevMaxFid, nextFid uint32

		origDir := syncDirFunc
		withSyncHooks(t, func(d string) error {
			if recording.Load() {
				db.vlog.filesLock.RLock()
				_, inMap := db.vlog.filesMap[nextFid]
				maxFid := db.vlog.maxFid
				db.vlog.filesLock.RUnlock()

				mu.Lock()
				syncedDirs = append(syncedDirs, d)
				if d == valueDir && (inMap || maxFid != prevMaxFid) {
					publishedAtSync = true
				}
				mu.Unlock()
			}
			return origDir(d)
		}, nil)

		db, _, valueDir = openSyncDirTestDB(t)
		prevMaxFid = db.vlog.maxFid
		nextFid = prevMaxFid + 1

		recording.Store(true)
		lf, err := db.vlog.createVlogFile()
		recording.Store(false)

		require.NoError(t, err)
		require.Equal(t, nextFid, lf.fid)

		mu.Lock()
		got := append([]string(nil), syncedDirs...)
		pub := publishedAtSync
		mu.Unlock()

		require.Contains(t, got, valueDir, "expected syncDir(%s), got %v", valueDir, got)
		require.False(t, pub, "new vlog must not be published before syncDir")
		require.Equal(t, nextFid, db.vlog.maxFid)
		require.Equal(t, lf, db.vlog.filesMap[nextFid])
	})

	t.Run("CleansUpOnSyncDirError", func(t *testing.T) {
		injectedErr := errors.New("injected syncDir error")
		var armed atomic.Bool
		origDir := syncDirFunc
		withSyncHooks(t, func(d string) error {
			if armed.Load() {
				return injectedErr
			}
			return origDir(d)
		}, nil)

		db, _, _ := openSyncDirTestDB(t)
		prevMaxFid := db.vlog.maxFid
		nextFid := prevMaxFid + 1
		nextPath := db.vlog.fpath(nextFid)

		armed.Store(true)
		defer armed.Store(false)
		_, err := db.vlog.createVlogFile()
		armed.Store(false)

		require.ErrorContains(t, err, injectedErr.Error())
		_, statErr := os.Stat(nextPath)
		require.True(t, os.IsNotExist(statErr), "expected %s to be deleted", nextPath)
		require.Equal(t, prevMaxFid, db.vlog.maxFid, "maxFid must remain unchanged")
		_, existsInMap := db.vlog.filesMap[nextFid]
		require.False(t, existsInMap, "filesMap must not contain failed fid %d", nextFid)

		lf, err := db.vlog.createVlogFile()
		require.NoError(t, err)
		require.Equal(t, nextFid, lf.fid)
	})
}
