/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package table

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dgraph-io/badger/v4/fb"
	"github.com/dgraph-io/badger/v4/options"
	"github.com/dgraph-io/badger/v4/pb"
	"github.com/dgraph-io/badger/v4/y"
	"github.com/dgraph-io/ristretto/v2"
)

func TestEncryptedIndexReusedWithinSeekAndKeySplits(t *testing.T) {
	dataKey := make([]byte, 32)
	for i := range dataKey {
		dataKey[i] = byte(i + 1)
	}
	cache, err := ristretto.NewCache(&ristretto.Config[uint64, *fb.TableIndex]{
		NumCounters: 100,
		// Reject every index insertion so each fetchIndex call is a cache miss.
		MaxCost:     1,
		BufferItems: 64,
		Metrics:     true,
	})
	require.NoError(t, err)
	defer cache.Close()

	opts := Options{
		BlockSize:          1024,
		BloomFalsePositive: 0.01,
		Compression:        options.None,
		DataKey:            &pb.DataKey{Data: dataKey},
		IndexCache:         cache,
	}
	tbl := buildTestTable(t, "key", 4000, opts)
	defer func() { require.NoError(t, tbl.DecrRef()) }()

	it := tbl.NewIterator(0)
	defer it.Close()

	before := cache.Metrics.Misses()
	it.Seek(y.KeyWithTs([]byte(key("key", 1777)), 0))
	require.True(t, it.Valid())
	require.Equal(t, key("key", 1777), string(y.ParseKey(it.Key())))
	require.Equal(t, "1777", string(it.Value().Value))
	// One index fetch for the binary search plus at most one per block read.
	require.LessOrEqual(t, cache.Metrics.Misses()-before, uint64(3))

	before = cache.Metrics.Misses()
	splits := tbl.KeySplits(8, nil)
	require.NotEmpty(t, splits)
	// The sampling loop must fetch the index only once.
	require.Equal(t, uint64(1), cache.Metrics.Misses()-before)
	for i, split := range splits {
		require.NotEmpty(t, split, fmt.Sprintf("split %d", i))
	}
}
