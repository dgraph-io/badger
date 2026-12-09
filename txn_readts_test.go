package badger

import (
	"fmt"
	"sync"
	"testing"
)

// TestConcurrentReadTsReaders runs read transactions beside commits. Every
// reader takes the oracle's read lock and registers its read mark; the
// writers take the write lock. A reader must see the value its own key holds,
// and a writer's read after its commit must see its write.
func TestConcurrentReadTsReaders(t *testing.T) {
	db, err := Open(DefaultOptions("").WithInMemory(true).WithLogger(nil))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	if err := db.Update(func(txn *Txn) error { return txn.Set([]byte("k"), []byte("v1")) }); err != nil {
		t.Fatalf("seed: %v", err)
	}

	const (
		readers    = 32
		writers    = 4
		iterations = 200
	)
	var wg sync.WaitGroup
	errs := make(chan error, readers+writers)
	for range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range iterations {
				if err := db.View(func(txn *Txn) error {
					item, err := txn.Get([]byte("k"))
					if err != nil {
						return err
					}
					return item.Value(func(v []byte) error {
						if string(v) != "v1" {
							return fmt.Errorf("read %q, want v1", v)
						}
						return nil
					})
				}); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	for i := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			key := fmt.Appendf(nil, "w%d", i)
			for j := range iterations {
				val := fmt.Appendf(nil, "x%d", j)
				if err := db.Update(func(txn *Txn) error { return txn.Set(key, val) }); err != nil {
					errs <- err
					return
				}
				if err := db.View(func(txn *Txn) error {
					item, err := txn.Get(key)
					if err != nil {
						return err
					}
					return item.Value(func(v []byte) error {
						if string(v) != string(val) {
							return fmt.Errorf("read %q, want %q", v, val)
						}
						return nil
					})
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
		t.Error(err)
	}
}
