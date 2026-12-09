package badger

import (
	"fmt"
	"sync"
	"testing"
)

// BenchmarkReadTsWriteWorkload runs the read amplification a write has in a
// metadata store: twelve short read transactions and one commit per
// operation. Short values keep the oracle's timestamp lock on the critical
// path. The readers share b.N iterations, so ns/op is per write operation.
func BenchmarkReadTsWriteWorkload(b *testing.B) {
	db, err := Open(DefaultOptions(b.TempDir()).WithLogger(nil))
	if err != nil {
		b.Fatalf("open: %v", err)
	}
	defer db.Close()
	value := make([]byte, 64)
	for i := range value {
		value[i] = byte(i)
	}
	if err := db.Update(func(txn *Txn) error {
		for i := range 12 {
			if err := txn.Set(fmt.Appendf(nil, "k%d", i), value); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		b.Fatalf("seed: %v", err)
	}

	for _, workers := range []int{16, 64} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			n := b.N
			var wg sync.WaitGroup
			errs := make(chan error, workers)
			wg.Add(workers)
			b.ResetTimer()
			for i := range workers {
				go func() {
					defer wg.Done()
					for j := i; j < n; j += workers {
						for r := range 12 {
							if err := db.View(func(txn *Txn) error {
								item, err := txn.Get(fmt.Appendf(nil, "k%d", r))
								if err != nil {
									return err
								}
								return item.Value(func(v []byte) error { return nil })
							}); err != nil {
								errs <- err
								return
							}
						}
						if err := db.Update(func(txn *Txn) error {
							return txn.Set(fmt.Appendf(nil, "w%d", i), value)
						}); err != nil {
							errs <- err
							return
						}
					}
				}()
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				b.Error(err)
			}
		})
	}
}
