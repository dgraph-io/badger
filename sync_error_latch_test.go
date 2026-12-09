/*
 * SPDX-FileCopyrightText: © 2017-2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package badger

import (
	"errors"
	"os"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

var errInjectedSync = errors.New("injected sync failure")

// failOnceHook returns a sync hook that fails the first time it is called
// and succeeds afterwards, simulating a transient fsync failure.
func failOnceHook() func() error {
	var calls atomic.Int32
	return func() error {
		if calls.Add(1) == 1 {
			return errInjectedSync
		}
		return nil
	}
}

func openSyncWritesDB(t *testing.T, mutate func(*Options)) (*DB, string) {
	t.Helper()
	dir, err := os.MkdirTemp("", "badger-test")
	require.NoError(t, err)
	t.Cleanup(func() { removeDir(dir) })

	opt := getTestOptions(dir)
	opt.SyncWrites = true
	if mutate != nil {
		mutate(&opt)
	}
	db, err := Open(opt)
	require.NoError(t, err)
	return db, dir
}

func setKey(db *DB, key, val string) error {
	return db.Update(func(txn *Txn) error {
		return txn.Set([]byte(key), []byte(val))
	})
}

// A WAL sync failure must latch: the failing batch and every later write
// fail with the sync error until the DB is reopened (#2374). Previously
// only the failing batch saw the error and later writes were acknowledged
// even though previously acknowledged data may have been lost by the
// failed fsync.
func TestSyncErrorLatchWAL(t *testing.T) {
	db, dir := openSyncWritesDB(t, nil)

	require.NoError(t, setKey(db, "k0", "v0"))

	db.walSyncHook = failOnceHook()
	err := setKey(db, "k1", "v1")
	require.ErrorIs(t, err, errInjectedSync)

	// The hook now succeeds, but writes must keep failing with the
	// latched error instead of being acknowledged.
	err = setKey(db, "k2", "v2")
	require.ErrorIs(t, err, errInjectedSync)
	require.ErrorIs(t, err, ErrSyncFailed)

	// Reads are unaffected.
	require.NoError(t, db.View(func(txn *Txn) error {
		_, err := txn.Get([]byte("k0"))
		return err
	}))

	// Reopening clears the latch.
	require.NoError(t, db.Close())
	opt := getTestOptions(dir)
	opt.SyncWrites = true
	db, err = Open(opt)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	require.NoError(t, setKey(db, "k3", "v3"))
}

// A value-log sync failure must fail the current batch (previously it was
// only logged and the batch was acknowledged) and latch subsequent writes.
func TestSyncErrorLatchValueLog(t *testing.T) {
	db, _ := openSyncWritesDB(t, func(opt *Options) {
		opt.ValueThreshold = 1 // Force values into the value log.
	})
	defer func() { require.NoError(t, db.Close()) }()

	require.NoError(t, setKey(db, "k0", "v0"))

	db.vlogSyncHook = failOnceHook()
	err := setKey(db, "k1", "v1")
	require.ErrorIs(t, err, errInjectedSync)

	err = setKey(db, "k2", "v2")
	require.ErrorIs(t, err, errInjectedSync)
	require.ErrorIs(t, err, ErrSyncFailed)
}

// A sync failure while rotating the value log (doneWriting) must also
// latch, even though that error was already propagated to the current
// batch before this fix.
func TestSyncErrorLatchValueLogRotation(t *testing.T) {
	db, _ := openSyncWritesDB(t, func(opt *Options) {
		opt.ValueThreshold = 1
		opt.ValueLogFileSize = 1 << 20
	})
	defer func() { require.NoError(t, db.Close()) }()

	bigVal := make([]byte, 600<<10)
	setBig := func(key string) error {
		return db.Update(func(txn *Txn) error {
			return txn.Set([]byte(key), bigVal)
		})
	}

	// First write stays in the initial vlog file; its per-batch sync is
	// vlog sync call #1.
	var syncCalls atomic.Int32
	db.vlogSyncHook = func() error {
		// Fail only the rotation sync (call #2, from doneWriting during
		// the second write); let the per-batch syncs succeed.
		if syncCalls.Add(1) == 2 {
			return errInjectedSync
		}
		return nil
	}
	require.NoError(t, setBig("k0"))

	// Second write crosses ValueLogFileSize and rotates; the rotation
	// sync fails and the batch must fail.
	err := setBig("k1")
	require.ErrorIs(t, err, errInjectedSync)

	// Later writes stay latched even though syncs succeed again.
	err = setBig("k2")
	require.ErrorIs(t, err, errInjectedSync)
	require.ErrorIs(t, err, ErrSyncFailed)
}

// If rotation succeeds but creating the next value-log file fails, and the
// deferred per-batch sync then fails too, the returned error must carry
// both causes: the caller has to be able to detect ErrSyncFailed even
// though the batch already failed for another reason.
func TestSyncErrorLatchValueLogCreateAndSyncFail(t *testing.T) {
	db, dir := openSyncWritesDB(t, func(opt *Options) {
		opt.ValueThreshold = 1
		opt.ValueLogFileSize = 1 << 20
	})
	defer func() { require.NoError(t, db.Close()) }()

	bigVal := make([]byte, 600<<10)
	setBig := func(key string) error {
		return db.Update(func(txn *Txn) error {
			return txn.Set([]byte(key), bigVal)
		})
	}

	var syncCalls atomic.Int32
	db.vlogSyncHook = func() error {
		// Call #1: per-batch sync of the first write. Call #2: rotation
		// sync in doneWriting. Call #3: deferred per-batch sync, which
		// fails after the file-creation error below.
		if syncCalls.Add(1) == 3 {
			return errInjectedSync
		}
		return nil
	}
	require.NoError(t, setBig("k0"))

	// Block creation of the next value-log file so rotation fails after
	// its sync succeeds.
	blocker := vlogFilePath(dir, db.vlog.maxFid+1)
	require.NoError(t, os.Mkdir(blocker, 0o755))

	err := setBig("k1")
	require.Error(t, err)
	require.ErrorIs(t, err, ErrSyncFailed)
	require.ErrorIs(t, err, errInjectedSync)
}

// Without SyncWrites there is no per-write durability promise and no
// sync on the write path, so nothing latches.
func TestSyncErrorNoLatchWithoutSyncWrites(t *testing.T) {
	dir, err := os.MkdirTemp("", "badger-test")
	require.NoError(t, err)
	defer removeDir(dir)

	opt := getTestOptions(dir)
	opt.SyncWrites = false
	opt.ValueThreshold = 1
	db, err := Open(opt)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	db.walSyncHook = func() error { return errInjectedSync }
	db.vlogSyncHook = func() error { return errInjectedSync }
	require.NoError(t, setKey(db, "k0", "v0"))
	require.NoError(t, setKey(db, "k1", "v1"))
}
