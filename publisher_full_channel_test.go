/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package badger_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	badger "github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/pb"
	"github.com/stretchr/testify/require"
)

// TestSubscribeUnsubscribeDoesNotDeadlockOnFullChannel checks that a slow
// subscriber with a full channel cannot block another subscriber from
// unsubscribing or the DB from closing.
func TestSubscribeUnsubscribeDoesNotDeadlockOnFullChannel(t *testing.T) {
	db, err := badger.Open(badger.DefaultOptions("").WithInMemory(true).WithLogger(nil))
	require.NoError(t, err)
	matches := []pb.Match{{Prefix: []byte("k")}}
	set := func(key string) error {
		return db.Update(func(txn *badger.Txn) error {
			return txn.Set([]byte(key), []byte("v"))
		})
	}

	// B consumes updates and acks each key.
	ctxB, cancelB := context.WithCancel(context.Background())
	acks := make(chan string, 4096)
	bDone := make(chan error, 1)
	go func() {
		bDone <- db.Subscribe(ctxB, func(kvs *badger.KVList) error {
			for _, kv := range kvs.Kv {
				acks <- string(kv.Key)
			}
			return nil
		}, matches)
	}()
	waitAck := func(key string, timeout time.Duration) bool {
		deadline := time.After(timeout)
		for {
			select {
			case got := <-acks:
				if got == key {
					return true
				}
			case <-deadline:
				return false
			}
		}
	}
	for i := 0; ; i++ {
		key := fmt.Sprintf("kb%05d", i)
		require.NoError(t, set(key))
		if waitAck(key, 20*time.Millisecond) {
			break
		}
		require.Less(t, i, 500, "subscriber B did not become ready")
	}

	// A blocks in its callback, so its sendCh fills up.
	ctxA, cancelA := context.WithCancel(context.Background())
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	go db.Subscribe(ctxA, func(*badger.KVList) error {
		once.Do(func() { close(started) })
		<-release
		return nil
	}, matches)
	for i := 0; ; i++ {
		require.NoError(t, set(fmt.Sprintf("ka%05d", i)))
		select {
		case <-started:
		case <-time.After(20 * time.Millisecond):
			require.Less(t, i, 500, "subscriber A did not receive its first update")
			continue
		}
		break
	}

	// Fill A's channel (cap 1000) until the publisher blocks on send.
	for i := 0; ; i++ {
		key := fmt.Sprintf("kf%06d", i)
		done := make(chan error, 1)
		go func() { done <- set(key) }()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(time.Second):
			i = 1 << 30 // write blocked on full subscriber channel
		}
		if i == 1<<30 || !waitAck(key, time.Second) {
			break
		}
		require.Less(t, i, 5000, "publisher did not block on subscriber A's full channel")
	}

	// B must be able to unsubscribe while the publisher is stuck.
	cancelB()
	select {
	case err := <-bDone:
		require.True(t, errors.Is(err, context.Canceled), "unexpected error: %v", err)
	case <-time.After(time.Second):
		t.Fatal("subscriber B deadlocked while unsubscribing")
	}

	// Keep A subscribed, start Close, then release its callback.
	closeDone := make(chan error, 1)
	go func() { closeDone <- db.Close() }()
	close(release)
	select {
	case err := <-closeDone:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("db.Close deadlocked")
	}
	cancelA()
}

// TestSubscribeInvalidMatchDoesNotHangClose checks that a failed Subscribe
// does not leave a stale subscriber that blocks DB.Close.
func TestSubscribeInvalidMatchDoesNotHangClose(t *testing.T) {
	db, err := badger.Open(badger.DefaultOptions("").WithInMemory(true).WithLogger(nil))
	require.NoError(t, err)
	err = db.Subscribe(context.Background(), func(*badger.KVList) error { return nil },
		[]pb.Match{{Prefix: []byte("k"), IgnoreBytes: "bad"}})
	require.Error(t, err)
	done := make(chan error, 1)
	go func() { done <- db.Close() }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("db.Close hung after failed Subscribe")
	}
}
