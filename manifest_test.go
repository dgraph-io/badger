/*
 * SPDX-FileCopyrightText: © 2017-2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package badger

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/dgraph-io/badger/v4/options"
	"github.com/dgraph-io/badger/v4/pb"
	"github.com/dgraph-io/badger/v4/table"
	"github.com/dgraph-io/badger/v4/y"
)

func TestManifestBasic(t *testing.T) {
	dir, err := os.MkdirTemp("", "badger-test")
	require.NoError(t, err)
	defer removeDir(dir)

	opt := getTestOptions(dir)
	{
		kv, err := Open(opt)
		require.NoError(t, err)
		n := 5000
		for i := 0; i < n; i++ {
			if (i % 10000) == 0 {
				fmt.Printf("Putting i=%d\n", i)
			}
			k := []byte(fmt.Sprintf("%16x", rand.Int63()))
			txnSet(t, kv, k, k, 0x00)
		}
		txnSet(t, kv, []byte("testkey"), []byte("testval"), 0x05)
		require.NoError(t, kv.validate())
		require.NoError(t, kv.Close())
	}

	kv, err := Open(opt)
	require.NoError(t, err)

	require.NoError(t, kv.View(func(txn *Txn) error {
		item, err := txn.Get([]byte("testkey"))
		require.NoError(t, err)
		require.EqualValues(t, "testval", string(getItemValue(t, item)))
		require.EqualValues(t, byte(0x05), item.UserMeta())
		return nil
	}))
	require.NoError(t, kv.Close())
}

func helpTestManifestFileCorruption(t *testing.T, off int64, errorContent string) {
	dir, err := os.MkdirTemp("", "badger-test")
	require.NoError(t, err)
	defer removeDir(dir)

	opt := getTestOptions(dir)
	{
		kv, err := Open(opt)
		require.NoError(t, err)
		require.NoError(t, kv.Close())
	}
	fp, err := os.OpenFile(filepath.Join(dir, ManifestFilename), os.O_RDWR, 0)
	require.NoError(t, err)
	// Mess with magic value or version to force error
	_, err = fp.WriteAt([]byte{'X'}, off)
	require.NoError(t, err)
	require.NoError(t, fp.Close())
	kv, err := Open(opt)
	defer func() {
		if kv != nil {
			kv.Close()
		}
	}()
	require.Error(t, err)
	require.Contains(t, err.Error(), errorContent)
}

func TestManifestMagic(t *testing.T) {
	helpTestManifestFileCorruption(t, 3, "bad magic")
}

func TestManifestVersion(t *testing.T) {
	helpTestManifestFileCorruption(t, 6, "unsupported version")
}

func TestManifestChecksum(t *testing.T) {
	helpTestManifestFileCorruption(t, 15, "checksum mismatch")
}

func key(prefix string, i int) string {
	return prefix + fmt.Sprintf("%04d", i)
}

// TODO - Move these to somewhere where table package can also use it.
// keyValues is n by 2 where n is number of pairs.
func buildTable(t *testing.T, keyValues [][]string, bopts table.Options) *table.Table {
	if bopts.BloomFalsePositive == 0 {
		bopts.BloomFalsePositive = 0.01
	}
	if bopts.BlockSize == 0 {
		bopts.BlockSize = 4 * 1024
	}
	b := table.NewTableBuilder(bopts)
	defer b.Close()
	// TODO: Add test for file garbage collection here. No files should be left after the tests here.

	filename := fmt.Sprintf("%s%s%d.sst", os.TempDir(), string(os.PathSeparator), rand.Uint32())

	sort.Slice(keyValues, func(i, j int) bool {
		return keyValues[i][0] < keyValues[j][0]
	})
	for _, kv := range keyValues {
		y.AssertTrue(len(kv) == 2)
		b.Add(y.KeyWithTs([]byte(kv[0]), 10), y.ValueStruct{
			Value:    []byte(kv[1]),
			Meta:     'A',
			UserMeta: 0,
		}, 0)
	}

	tbl, err := table.CreateTable(filename, b)
	require.NoError(t, err)
	return tbl
}

func TestOverlappingKeyRangeError(t *testing.T) {
	// [Aman] This test is not making sense to me right now. When fixing warnings from
	// linter, I realized that the runCompactDef function below always returns error.
	t.Skip()

	buildTestTable := func(t *testing.T, prefix string, n int, opts table.Options) *table.Table {
		y.AssertTrue(n <= 10000)
		keyValues := make([][]string, n)
		for i := 0; i < n; i++ {
			k := key(prefix, i)
			v := fmt.Sprintf("%d", i)
			keyValues[i] = []string{k, v}
		}
		return buildTable(t, keyValues, opts)
	}

	dir, err := os.MkdirTemp("", "badger-test")
	require.NoError(t, err)
	defer removeDir(dir)
	kv, err := Open(DefaultOptions(dir))
	require.NoError(t, err)
	defer func() { require.NoError(t, kv.Close()) }()

	lh0 := newLevelHandler(kv, 0)
	lh1 := newLevelHandler(kv, 1)
	opts := table.Options{ChkMode: options.OnTableAndBlockRead}
	t1 := buildTestTable(t, "k", 2, opts)
	defer func() { require.NoError(t, t1.DecrRef()) }()

	done := lh0.tryAddLevel0Table(t1)
	require.Equal(t, true, done)
	cd := compactDef{
		thisLevel: lh0,
		nextLevel: lh1,
		t:         kv.lc.levelTargets(),
	}
	cd.t.baseLevel = 1

	manifest := createManifest()
	lc, err := newLevelsController(kv, &manifest)
	require.NoError(t, err)
	done = lc.fillTablesL0(&cd)
	require.Equal(t, true, done)
	require.NoError(t, lc.runCompactDef(-1, 0, cd))

	t2 := buildTestTable(t, "l", 2, opts)
	defer func() { require.NoError(t, t2.DecrRef()) }()
	done = lh0.tryAddLevel0Table(t2)
	require.Equal(t, true, done)

	cd = compactDef{
		thisLevel: lh0,
		nextLevel: lh1,
		t:         kv.lc.levelTargets(),
	}
	cd.t.baseLevel = 1
	lc.fillTablesL0(&cd)
	require.NoError(t, lc.runCompactDef(-1, 0, cd))
}

func TestManifestRewrite(t *testing.T) {
	dir, err := os.MkdirTemp("", "badger-test")
	require.NoError(t, err)

	db, err := Open(DefaultOptions(dir))
	require.NoError(t, err, "error while opening db")

	defer func() {
		require.NoError(t, db.Close())
		removeDir(dir)
	}()

	deletionsThreshold := 10

	mf, m, err := helpOpenOrCreateManifestFile(dir, false, 0, deletionsThreshold, db.opt)
	defer func() {
		if mf != nil {
			mf.close()
		}
	}()
	require.NoError(t, err)
	require.Equal(t, 0, m.Creations)
	require.Equal(t, 0, m.Deletions)

	err = mf.addChanges([]*pb.ManifestChange{
		newCreateChange(0, 0, 0, 0),
	}, db.opt)
	require.NoError(t, err)

	for i := uint64(0); i < uint64(deletionsThreshold*3); i++ {
		ch := []*pb.ManifestChange{
			newCreateChange(i+1, 0, 0, 0),
			newDeleteChange(i),
		}
		err := mf.addChanges(ch, db.opt)
		require.NoError(t, err)
	}
	err = mf.close()
	require.NoError(t, err)
	mf = nil
	mf, m, err = helpOpenOrCreateManifestFile(dir, false, 0, deletionsThreshold, db.opt)
	require.NoError(t, err)
	require.Equal(t, map[uint64]TableManifest{
		uint64(deletionsThreshold * 3): {Level: 0},
	}, m.Tables)
}

func TestConcurrentManifestCompaction(t *testing.T) {
	dir, err := os.MkdirTemp("", "badger-test")
	require.NoError(t, err)
	defer removeDir(dir)

	db, err := Open(DefaultOptions(dir))
	require.NoError(t, err, "error while opening db")
	defer func() {
		require.NoError(t, db.Close())
	}()

	// overwrite the sync function to make this race condition easily reproducible
	syncFunc = func(f *os.File) error {
		// effectively making the Sync() take around 1s makes this reproduce every time
		time.Sleep(1 * time.Second)
		return f.Sync()
	}

	mf, _, err := helpOpenOrCreateManifestFile(dir, false, 0, 0, db.opt)
	require.NoError(t, err)

	cs := &pb.ManifestChangeSet{}
	for i := uint64(0); i < 1000; i++ {
		cs.Changes = append(cs.Changes,
			newCreateChange(i, 0, 0, 0),
			newDeleteChange(i),
		)
	}

	// simulate 2 concurrent compaction threads
	n := 2
	wg := sync.WaitGroup{}
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			require.NoError(t, mf.addChanges(cs.Changes, db.opt))
		}()
	}
	wg.Wait()

	require.NoError(t, mf.close())
}

func TestAddChangesRollsBackManifestOnSyncFailure(t *testing.T) {
	dir, err := os.MkdirTemp("", "badger-test")
	require.NoError(t, err)
	defer removeDir(dir)

	db, err := Open(DefaultOptions(dir))
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	mf, _, err := helpOpenOrCreateManifestFile(dir, false, 0, 1000, db.opt)
	require.NoError(t, err)
	defer func() { require.NoError(t, mf.close()) }()

	original := syncFunc
	t.Cleanup(func() { syncFunc = original })
	failed := false
	syncFunc = func(f *os.File) error {
		if !failed {
			failed = true
			return fmt.Errorf("simulated fsync failure")
		}
		return nil
	}

	err = mf.addChanges([]*pb.ManifestChange{newCreateChange(1, 0, 0, 0)}, db.opt)
	require.Error(t, err)
	require.Empty(t, mf.manifest.Tables, "a failed sync must not leave the manifest believing table 1 exists")

	syncFunc = original

	err = mf.addChanges([]*pb.ManifestChange{newCreateChange(2, 0, 0, 0)}, db.opt)
	require.NoError(t, err)
	require.Equal(t, map[uint64]TableManifest{2: {Level: 0}}, mf.manifest.Tables)
}

// The failed bytes must be cut from the file too, or a later sync would persist them.
func TestAddChangesTruncatesOnDiskOnSyncFailure(t *testing.T) {
	dir, err := os.MkdirTemp("", "badger-test")
	require.NoError(t, err)
	defer removeDir(dir)

	db, err := Open(DefaultOptions(dir))
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	mf, _, err := helpOpenOrCreateManifestFile(dir, false, 0, 1000, db.opt)
	require.NoError(t, err)

	original := syncFunc
	t.Cleanup(func() { syncFunc = original })
	failed := false
	syncFunc = func(f *os.File) error {
		if !failed {
			failed = true
			return fmt.Errorf("simulated fsync failure")
		}
		return nil
	}
	require.Error(t, mf.addChanges([]*pb.ManifestChange{newCreateChange(1, 0, 0, 0)}, db.opt))

	syncFunc = original
	require.NoError(t, mf.addChanges([]*pb.ManifestChange{newCreateChange(2, 0, 0, 0)}, db.opt))
	require.NoError(t, mf.close())

	mf, m, err := helpOpenOrCreateManifestFile(dir, false, 0, 1000, db.opt)
	require.NoError(t, err)
	defer func() { require.NoError(t, mf.close()) }()
	require.Equal(t, map[uint64]TableManifest{2: {Level: 0}}, m.Tables)
}

// If a failed append can't be cut out of the file, the next append has to retry that
// first. It must fail while storage is still broken and succeed once it recovers.
func TestAddChangesRetriesUndoBeforeNextAppend(t *testing.T) {
	dir, err := os.MkdirTemp("", "badger-test")
	require.NoError(t, err)
	defer removeDir(dir)

	db, err := Open(DefaultOptions(dir))
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	mf, _, err := helpOpenOrCreateManifestFile(dir, false, 0, 1000, db.opt)
	require.NoError(t, err)

	original := syncFunc
	t.Cleanup(func() { syncFunc = original })
	syncFunc = func(f *os.File) error { return fmt.Errorf("simulated fsync failure") }
	require.Error(t, mf.addChanges([]*pb.ManifestChange{newCreateChange(1, 0, 0, 0)}, db.opt))
	require.Error(t, mf.addChanges([]*pb.ManifestChange{newCreateChange(2, 0, 0, 0)}, db.opt))
	require.Empty(t, mf.manifest.Tables)

	syncFunc = original
	require.NoError(t, mf.addChanges([]*pb.ManifestChange{newCreateChange(3, 0, 0, 0)}, db.opt))
	require.NoError(t, mf.close())

	mf, m, err := helpOpenOrCreateManifestFile(dir, false, 0, 1000, db.opt)
	require.NoError(t, err)
	defer func() { require.NoError(t, mf.close()) }()
	require.Equal(t, map[uint64]TableManifest{3: {Level: 0}}, m.Tables)
}

// Close must retry a pending cut and must not report success if it still fails, otherwise a
// rejected record stays in the file and is replayed on reopen.
func TestManifestCloseRetriesPendingUndo(t *testing.T) {
	setup := func(t *testing.T) (string, *manifestFile, Options) {
		dir, err := os.MkdirTemp("", "badger-test")
		require.NoError(t, err)
		t.Cleanup(func() { removeDir(dir) })

		db, err := Open(DefaultOptions(dir))
		require.NoError(t, err)
		opt := db.opt
		mf, _, err := helpOpenOrCreateManifestFile(dir, false, 0, 1000, opt)
		require.NoError(t, err)
		fi, err := mf.fp.Stat()
		require.NoError(t, err)
		require.NoError(t, mf.addChanges([]*pb.ManifestChange{newCreateChange(1, 0, 0, 0)}, opt))
		// Stand in for a record that was rejected but could not be cut out of the file.
		mf.undoPending, mf.undoOffset = true, fi.Size()
		require.NoError(t, db.Close())
		return dir, mf, opt
	}

	t.Run("retries the cut", func(t *testing.T) {
		dir, mf, opt := setup(t)
		require.NoError(t, mf.close())
		mf, m, err := helpOpenOrCreateManifestFile(dir, false, 0, 1000, opt)
		require.NoError(t, err)
		defer func() { require.NoError(t, mf.close()) }()
		require.Empty(t, m.Tables)
	})

	t.Run("reports a cut that still fails", func(t *testing.T) {
		dir, err := os.MkdirTemp("", "badger-test")
		require.NoError(t, err)
		defer removeDir(dir)
		db, err := Open(DefaultOptions(dir))
		require.NoError(t, err)
		defer func() { require.NoError(t, db.Close()) }()
		mf, _, err := helpOpenOrCreateManifestFile(dir, false, 0, 1000, db.opt)
		require.NoError(t, err)

		// A failed sync followed by a failed cut leaves the record in the file.
		original := syncFunc
		t.Cleanup(func() { syncFunc = original })
		syncFunc = func(f *os.File) error { return fmt.Errorf("simulated fsync failure") }
		require.Error(t, mf.addChanges([]*pb.ManifestChange{newCreateChange(1, 0, 0, 0)}, db.opt))
		require.True(t, mf.undoPending)

		err = mf.close()
		require.ErrorContains(t, err, "could not be undone on close")
		_, statErr := mf.fp.Stat()
		require.Error(t, statErr, "the file is closed even when the cut fails")
	})
}
