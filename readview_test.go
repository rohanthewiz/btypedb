package btypedb

import (
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"
)

// TestReadViewFreezesWriterState: a view of a writable transaction sees
// the transaction's writes up to the call and none after, keeps that
// state through the parent's commit, and is read-only.
func TestReadViewFreezesWriterState(t *testing.T) {
	db := openStr(t, filepath.Join(t.TempDir(), "v.db"), WithSyncPolicy(SyncNever))
	defer db.Close()
	if err := db.Set("c", "committed"); err != nil {
		t.Fatal(err)
	}

	tx, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Set("a", "1"); err != nil {
		t.Fatal(err)
	}
	view, err := tx.ReadView()
	if err != nil {
		t.Fatal(err)
	}
	defer view.Rollback()

	// Writes after the view: an overwrite, an insert, a delete of a key
	// the head holds.
	if err := tx.Set("a", "2"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Set("b", "1"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Delete("c"); err != nil {
		t.Fatal(err)
	}

	check := func(when string) {
		t.Helper()
		if v, ok := view.Get("a"); !ok || v != "1" {
			t.Fatalf("%s: view a = %q, %v; want 1 (the write before the view)", when, v, ok)
		}
		if _, ok := view.Get("b"); ok {
			t.Fatalf("%s: view sees b, written after it", when)
		}
		if v, ok := view.Get("c"); !ok || v != "committed" {
			t.Fatalf("%s: view c = %q, %v; want the committed value", when, v, ok)
		}
		var keys []string
		for k := range view.Keys() {
			keys = append(keys, k)
		}
		if fmt.Sprint(keys) != "[a c]" {
			t.Fatalf("%s: view keys = %v; want [a c]", when, keys)
		}
	}
	check("before commit")
	if v, _ := tx.Get("a"); v != "2" {
		t.Fatalf("parent a = %q; want 2", v)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	check("after commit")
	if v, _ := db.Get("a"); v != "2" {
		t.Fatalf("head a = %q after commit; want 2", v)
	}

	if err := view.Set("x", "1"); !errors.Is(err, ErrTxNotWritable) {
		t.Fatalf("view.Set = %v; want ErrTxNotWritable", err)
	}
	if _, err := view.Delete("a"); !errors.Is(err, ErrTxNotWritable) {
		t.Fatalf("view.Delete = %v; want ErrTxNotWritable", err)
	}
	if view.TracksReads() {
		t.Fatal("a view of a default-mode transaction tracks reads")
	}
}

// TestReadViewOutlivesParent: rolling the parent back, to a savepoint or
// entirely, leaves an open view's state alone, and the view is released
// by its own Rollback, with nothing held after.
func TestReadViewOutlivesParent(t *testing.T) {
	db := openStr(t, filepath.Join(t.TempDir(), "v.db"), WithSyncPolicy(SyncNever))
	defer db.Close()

	tx, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	sp, err := tx.Savepoint()
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Set("a", "1"); err != nil {
		t.Fatal(err)
	}
	view, err := tx.ReadView()
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.RollbackTo(sp); err != nil {
		t.Fatal(err)
	}
	if _, ok := tx.Get("a"); ok {
		t.Fatal("parent kept a past RollbackTo")
	}
	if v, ok := view.Get("a"); !ok || v != "1" {
		t.Fatalf("view a = %q, %v after parent's RollbackTo; want 1", v, ok)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if v, ok := view.Get("a"); !ok || v != "1" {
		t.Fatalf("view a = %q, %v after parent's Rollback; want 1", v, ok)
	}
	if err := view.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got := view.shared.refs.Load(); got != deadRefs {
		t.Fatalf("view refs after Rollback = %d; want deadRefs (released)", got)
	}
	if _, ok := view.Get("a"); ok {
		t.Fatal("a finished view still reads")
	}
	if db.Contains("a") {
		t.Fatal("rolled-back write reached the head")
	}
	// Finishing twice is harmless, as for any transaction.
	if err := view.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := view.Commit(); !errors.Is(err, ErrTxClosed) {
		t.Fatalf("Commit after Rollback = %v; want ErrTxClosed", err)
	}
}

// TestReadViewOfReadOnly: a read-only transaction's view shares its
// snapshot (one more reference, no copy), and the snapshot is released
// only after both have finished, in either order.
func TestReadViewOfReadOnly(t *testing.T) {
	for _, viewFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("viewFirst=%v", viewFirst), func(t *testing.T) {
			db := openStr(t, filepath.Join(t.TempDir(), "v.db"), WithSyncPolicy(SyncNever))
			defer db.Close()
			if err := db.Set("a", "1"); err != nil {
				t.Fatal(err)
			}
			ro := mustBeginRead(t, db)
			before := ro.shared.refs.Load()
			view, err := ro.ReadView()
			if err != nil {
				t.Fatal(err)
			}
			if view.shared != ro.shared || view.state != ro.state {
				t.Fatal("a read-only transaction's view took its own snapshot")
			}
			if got := ro.shared.refs.Load(); got != before+1 {
				t.Fatalf("refs = %d after ReadView; want %d", got, before+1)
			}
			// A write uncaches the shared snapshot, so the two
			// transactions are its last holders.
			if err := db.Set("a", "2"); err != nil {
				t.Fatal(err)
			}
			first, second := ro, view
			if viewFirst {
				first, second = view, ro
			}
			if err := first.Rollback(); err != nil {
				t.Fatal(err)
			}
			if v, _ := second.Get("a"); v != "1" {
				t.Fatalf("remaining holder reads a = %q; want 1", v)
			}
			if got := second.shared.refs.Load(); got != 1 {
				t.Fatalf("refs = %d with one holder left; want 1", got)
			}
			if err := second.Rollback(); err != nil {
				t.Fatal(err)
			}
			if got := second.shared.refs.Load(); got != deadRefs {
				t.Fatalf("refs = %d after both finished; want deadRefs", got)
			}
		})
	}
}

// TestReadViewClosedParent: a finished transaction has no state to view.
func TestReadViewClosedParent(t *testing.T) {
	db := openStr(t, filepath.Join(t.TempDir(), "v.db"), WithSyncPolicy(SyncNever))
	defer db.Close()
	for _, writable := range []bool{false, true} {
		tx, err := db.Begin(writable)
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ReadView(); !errors.Is(err, ErrTxClosed) {
			t.Fatalf("writable=%v: ReadView after Rollback = %v; want ErrTxClosed", writable, err)
		}
	}
}

// TestReadViewOCC: in concurrent-writes mode a view of a tracking
// transaction records its reads on the parent, so a commit that
// overwrites a key read only through the view fails the parent's
// Commit, and a parent whose ops merely replay onto a moved head
// leaves the view as it was.
func TestReadViewOCC(t *testing.T) {
	db := openStr(t, filepath.Join(t.TempDir(), "v.db"), WithSyncPolicy(SyncNever), WithConcurrentWrites())
	defer db.Close()

	begin := func(track bool) *Tx[string, string] {
		t.Helper()
		tx, err := db.Begin(true)
		if err != nil {
			t.Fatal(err)
		}
		if track {
			tx.TrackReads()
		}
		if err := tx.Set("a", "1"); err != nil {
			t.Fatal(err)
		}
		return tx
	}

	// Tracking: the view's mark is the parent's (made here through a
	// view of the view, so the forwarding holds for nested views).
	tx := begin(false)
	if tx.TracksReads() {
		t.Fatal("TracksReads before TrackReads")
	}
	tx.TrackReads()
	if !tx.TracksReads() {
		t.Fatal("TracksReads false after TrackReads in concurrent-writes mode")
	}
	view, err := tx.ReadView()
	if err != nil {
		t.Fatal(err)
	}
	if !view.TracksReads() {
		t.Fatal("a tracking parent's view reports TracksReads false")
	}
	// A view of the view reads for the same parent.
	inner, err := view.ReadView()
	if err != nil {
		t.Fatal(err)
	}
	if !inner.TracksReads() {
		t.Fatal("a view of a tracking parent's view reports TracksReads false")
	}
	inner.MarkRead("z")
	inner.Rollback()
	if err := db.Set("z", "other"); err != nil { // a conflicting commit
		t.Fatal(err)
	}
	if err := tx.Commit(); !errors.Is(err, ErrTxConflict) {
		t.Fatalf("parent commit = %v; want ErrTxConflict for the view's read", err)
	}
	if view.TracksReads() {
		t.Fatal("view reports TracksReads after the parent finished")
	}
	view.MarkRead("y") // the parent is gone: a no-op, not a panic
	view.Rollback()

	// The same with a range claim.
	tx = begin(true)
	view, err = tx.ReadView()
	if err != nil {
		t.Fatal(err)
	}
	view.MarkReadRange("r0", "r9")
	if err := db.Set("r5", "other"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); !errors.Is(err, ErrTxConflict) {
		t.Fatalf("parent commit = %v; want ErrTxConflict for the view's range", err)
	}
	view.Rollback()

	// Not tracking: the view records nothing, and the parent's commit
	// replays onto the moved head without touching the view.
	tx = begin(false)
	view, err = tx.ReadView()
	if err != nil {
		t.Fatal(err)
	}
	defer view.Rollback()
	if view.TracksReads() {
		t.Fatal("view of a non-tracking parent reports TracksReads")
	}
	view.MarkRead("q")
	if _, ok := view.Get("q"); ok {
		t.Fatal("view sees q")
	}
	if err := db.Set("q", "other"); err != nil { // moves the head
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("parent commit = %v; a non-tracking parent validates no reads", err)
	}
	if v, ok := view.Get("a"); !ok || v != "1" {
		t.Fatalf("view a = %q, %v after replayed commit; want 1", v, ok)
	}
	if _, ok := view.Get("q"); ok {
		t.Fatal("view sees q after the head moved")
	}
	if v, _ := db.Get("q"); v != "other" {
		t.Fatalf("head q = %q; want other", v)
	}
}

// TestReadViewHammer is the race-detector check: a parent keeps writing
// (and committing, then starting over) while views of it are read from
// other goroutines and released at random points, against concurrent
// commits from other writers. Each view must keep reading exactly the
// counter value it was taken at.
func TestReadViewHammer(t *testing.T) {
	for _, occ := range []bool{false, true} {
		t.Run(fmt.Sprintf("occ=%v", occ), func(t *testing.T) {
			opts := []Option{WithSyncPolicy(SyncNever)}
			if occ {
				opts = append(opts, WithConcurrentWrites())
			}
			db := openStr(t, filepath.Join(t.TempDir(), "h.db"), opts...)
			defer db.Close()
			for i := range 200 {
				if err := db.Set(fmt.Sprintf("k%03d", i), "0"); err != nil {
					t.Fatal(err)
				}
			}

			stop := make(chan struct{})
			var wg sync.WaitGroup
			errc := make(chan error, 16)
			// Other writers, to churn the head under the parent.
			wg.Go(func() {
				for i := 0; ; i++ {
					select {
					case <-stop:
						return
					default:
					}
					_ = db.Set(fmt.Sprintf("o%03d", i%50), strconv.Itoa(i))
				}
			})

			views := make(chan struct {
				v    *Tx[string, string]
				want string
			}, 64)
			for range 4 {
				wg.Go(func() {
					for vw := range views {
						for range 3 {
							if got, _ := vw.v.Get("counter"); got != vw.want {
								errc <- fmt.Errorf("view counter = %q; want %q", got, vw.want)
							}
							n := 0
							for range vw.v.Ascend("k") {
								n++
							}
							if n < 200 {
								errc <- fmt.Errorf("view scan saw %d keys; want >= 200", n)
							}
						}
						vw.v.Rollback()
					}
				})
			}

			for round := range 20 {
				tx, err := db.Begin(true)
				if err != nil {
					t.Fatal(err)
				}
				for i := range 50 {
					val := strconv.Itoa(round*100 + i)
					if err := tx.Set("counter", val); err != nil {
						t.Fatal(err)
					}
					if err := tx.Set(fmt.Sprintf("k%03d", (round*50+i)%200), val); err != nil {
						t.Fatal(err)
					}
					v, err := tx.ReadView()
					if err != nil {
						t.Fatal(err)
					}
					views <- struct {
						v    *Tx[string, string]
						want string
					}{v, val}
				}
				// occ: the parent's ops do not touch the o* keys, so a
				// moved head usually replays instead of conflicting. The
				// churn writer commits thousands of times meanwhile,
				// though, and once the validation ring has evicted part
				// of the parent's span the commit conflicts by design
				// (safety can no longer be proven). The views are what
				// is under test, and they keep their state either way.
				if err := tx.Commit(); err != nil && !(occ && errors.Is(err, ErrTxConflict)) {
					t.Fatal(err)
				}
			}
			close(views)
			close(stop)
			wg.Wait()
			close(errc)
			for err := range errc {
				t.Fatal(err)
			}
		})
	}
}

// TestGetClockOnlyForDeadlines: Get no longer reads the clock up front,
// so expiry must still hold for the keys that have a deadline, through
// Get, GetBytes, Contains and Delete's visibility report, while keys
// without one read as before.
func TestGetClockOnlyForDeadlines(t *testing.T) {
	db := openStr(t, filepath.Join(t.TempDir(), "c.db"), WithSyncPolicy(SyncNever))
	defer db.Close()
	if err := db.Set("plain", "p"); err != nil {
		t.Fatal(err)
	}
	if err := db.SetTTL("short", "s", 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := db.SetTTL("long", "l", time.Hour); err != nil {
		t.Fatal(err)
	}
	time.Sleep(40 * time.Millisecond)

	if v, ok := db.Get("plain"); !ok || v != "p" {
		t.Fatalf("DB.Get(plain) = %q, %v", v, ok)
	}
	if _, ok := db.Get("short"); ok {
		t.Fatal("DB.Get sees an expired key")
	}
	tx, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, ok := tx.Get("short"); ok {
		t.Fatal("Tx.Get sees an expired key")
	}
	if _, ok := GetBytes(tx, []byte("short")); ok {
		t.Fatal("GetBytes sees an expired key")
	}
	if tx.Contains("short") {
		t.Fatal("Contains sees an expired key")
	}
	if v, ok := tx.Get("long"); !ok || v != "l" {
		t.Fatalf("Tx.Get(long) = %q, %v; want l", v, ok)
	}
	if v, ok := tx.Get("plain"); !ok || v != "p" {
		t.Fatalf("Tx.Get(plain) = %q, %v; want p", v, ok)
	}
	if visible, err := tx.Delete("short"); err != nil || visible {
		t.Fatalf("Delete(expired) = %v, %v; want false, nil", visible, err)
	}
	if visible, err := tx.Delete("long"); err != nil || !visible {
		t.Fatalf("Delete(live with deadline) = %v, %v; want true, nil", visible, err)
	}
	if visible, err := tx.Delete("plain"); err != nil || !visible {
		t.Fatalf("Delete(plain) = %v, %v; want true, nil", visible, err)
	}
}

// TestGetBytesBorrowsKey: GetBytes finds what Get finds, the empty key
// included, and the caller may overwrite its buffer right after.
func TestGetBytesBorrowsKey(t *testing.T) {
	db := openStr(t, filepath.Join(t.TempDir(), "b.db"), WithSyncPolicy(SyncNever))
	defer db.Close()
	for _, k := range []string{"", "a", "ab", "b"} {
		if err := db.Set(k, "v"+k); err != nil {
			t.Fatal(err)
		}
	}
	tx := mustBeginRead(t, db)
	defer tx.Rollback()
	buf := make([]byte, 0, 8)
	for _, k := range []string{"", "a", "ab", "b", "c"} {
		buf = append(buf[:0], k...)
		v, ok := GetBytes(tx, buf)
		wv, wok := tx.Get(k)
		if v != wv || ok != wok {
			t.Fatalf("GetBytes(%q) = %q, %v; Get = %q, %v", k, v, ok, wv, wok)
		}
		// Reusing the buffer must not disturb anything the store holds.
		buf = append(buf[:0], "zzzz"...)
	}
	if v, _ := tx.Get("ab"); v != "vab" {
		t.Fatalf("after buffer reuse, Get(ab) = %q", v)
	}
	if got := testing.AllocsPerRun(100, func() {
		buf = append(buf[:0], "ab"...)
		GetBytes(tx, buf)
	}); got != 0 {
		t.Fatalf("GetBytes allocates %v per call; want 0", got)
	}
}

// BenchmarkTxGet is a point read in a transaction over 100k string
// keys, the shape of bytdb's row fetch per index entry. "ttl" puts one
// deadline in the store, so the per-key deadline lookup runs; "bytes"
// reads through GetBytes from a reused buffer.
func BenchmarkTxGet(b *testing.B) {
	for _, mode := range []string{"plain", "ttl", "bytes"} {
		b.Run(mode, func(b *testing.B) {
			db, err := Open(filepath.Join(b.TempDir(), "b.db"), StringCodec, StringCodec, WithSyncPolicy(SyncNever))
			if err != nil {
				b.Fatal(err)
			}
			defer db.Close()
			const n = 100_000
			keys := make([]string, n)
			if err := db.Update(func(tx *Tx[string, string]) error {
				for i := range n {
					keys[i] = fmt.Sprintf("row/%08d/with-a-longer-key-tail", i)
					if err := tx.Set(keys[i], "v"); err != nil {
						return err
					}
				}
				if mode == "ttl" {
					return tx.SetTTL("~expiring", "v", time.Hour)
				}
				return nil
			}); err != nil {
				b.Fatal(err)
			}
			tx, err := db.Begin(false)
			if err != nil {
				b.Fatal(err)
			}
			defer tx.Rollback()
			var buf []byte
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				k := keys[i%n]
				var ok bool
				if mode == "bytes" {
					buf = append(buf[:0], k...)
					_, ok = GetBytes(tx, buf)
				} else {
					_, ok = tx.Get(k)
				}
				if !ok {
					b.Fatal("missing")
				}
			}
		})
	}
}
