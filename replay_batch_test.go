package btypedb

// replay_batch_test.go: replay of transactions too large to hold in
// memory while they are checked, which are read twice (see replayLog).

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// replayed is everything replayLog reports about a log.
type replayed struct {
	applied             []string
	validLen, parsedLen int64
}

func replayWith(t *testing.T, log []byte, holdLimit int64, reuse bool) replayed {
	t.Helper()
	var out replayed
	section := func(off, n int64) io.Reader { return bytes.NewReader(log[off : off+n]) }
	valid, parsed, err := replayLog(bytes.NewReader(log), section, holdLimit, reuse, func(rec walRecord) error {
		out.applied = append(out.applied, fmt.Sprintf("%d %q=%q", rec.op, rec.key, rec.val))
		return nil
	})
	if err != nil {
		t.Fatalf("holdLimit %d, reuse %v: %v", holdLimit, reuse, err)
	}
	out.validLen, out.parsedLen = valid, parsed
	return out
}

// TestReplayTwoPassAgrees: whether a batch is held or read twice must
// not show in anything but memory. Random logs of single records and
// batches, whole and then damaged in the ways a crash or bitrot leaves
// them, replay to the same records and the same two offsets at every hold
// limit. The offsets matter as much as the records: Open truncates the
// file at one and tells a torn tail from corruption by the other.
func TestReplayTwoPassAgrees(t *testing.T) {
	seed := uint64(time.Now().UnixNano())
	rng := rand.New(rand.NewPCG(seed, 0))
	useful := 0
	for round := range 400 {
		var log []byte
		record := func() {
			key := fmt.Appendf(nil, "k%d", rng.IntN(50))
			if rng.IntN(5) == 0 {
				log = appendRecord(log, opDelete, key, nil)
				return
			}
			log = appendRecord(log, opSet, key, bytes.Repeat([]byte{byte(rng.IntN(256))}, rng.IntN(60)))
		}
		for range 1 + rng.IntN(6) {
			if rng.IntN(3) == 0 {
				record()
				continue
			}
			n := rng.IntN(12) // 0 and 1 never come from Commit but are legal
			log = appendRecord(log, opBatch, nil, binary.LittleEndian.AppendUint64(nil, uint64(n)))
			for range n {
				record()
			}
		}
		damaged := slices.Clone(log)
		kind := "none"
		switch rng.IntN(5) {
		case 0:
			kind = "cut short"
			damaged = damaged[:rng.IntN(len(damaged)+1)]
		case 1:
			kind = "flipped bit"
			damaged[rng.IntN(len(damaged))] ^= 1 << rng.IntN(8)
		case 2:
			kind = "bytes lost from the middle"
			at := rng.IntN(len(damaged))
			damaged = slices.Delete(damaged, at, min(len(damaged), at+1+rng.IntN(40)))
		case 3:
			kind = "junk after the end"
			for range rng.IntN(40) {
				damaged = append(damaged, byte(rng.IntN(256)))
			}
		}
		want := replayWith(t, damaged, math.MaxInt64, false) // holds every batch
		for _, limit := range []int64{0, 1, 64, 200, maxHeldBatch} {
			for _, reuse := range []bool{false, true} {
				got := replayWith(t, damaged, limit, reuse)
				if !slices.Equal(got.applied, want.applied) || got.validLen != want.validLen || got.parsedLen != want.parsedLen {
					t.Fatalf("seed %d round %d (%s), holdLimit %d, reuse %v:\n got %d records, valid %d, parsed %d\nwant %d records, valid %d, parsed %d",
						seed, round, kind, limit, reuse, len(got.applied), got.validLen, got.parsedLen,
						len(want.applied), want.validLen, want.parsedLen)
				}
			}
		}
		if len(want.applied) > 0 {
			useful++
		}
	}
	if useful < 200 {
		t.Errorf("only %d of 400 logs applied anything; the test is not testing much", useful)
	}
}

// TestReplaySecondReadDiffers: a batch that was intact on the first read
// and is not on the second fails the replay. Treating it as a torn tail
// would have Open keep half a transaction and truncate the rest.
func TestReplaySecondReadDiffers(t *testing.T) {
	log := appendRecord(nil, opBatch, nil, binary.LittleEndian.AppendUint64(nil, 3))
	for i := range 3 {
		log = appendRecord(log, opSet, fmt.Appendf(nil, "k%d", i), []byte("value"))
	}
	broken := slices.Clone(log)
	broken[len(broken)-6] ^= 1 // in the last member's value
	applied := 0
	_, _, err := replayLog(bytes.NewReader(log),
		func(off, n int64) io.Reader { return bytes.NewReader(broken[off : off+n]) },
		0, true, func(walRecord) error { applied++; return nil })
	if err == nil || !strings.Contains(err.Error(), "differently the second time") {
		t.Fatalf("err = %v after %d records, want a failed second read", err, applied)
	}
}

// bigTx is the size of the large transactions below: many times
// maxHeldBatch, and enough that holding it would dwarf everything else
// Open allocates.
const (
	bigTxKeys = 400
	bigTxVal  = 64 << 10
	bigTx     = bigTxKeys * bigTxVal // 25 MiB
)

// bigTxDB writes one small transaction and then one of bigTx bytes that
// also overwrites, deletes and sets a TTL. It returns the path and the
// size of the log before the large one.
func bigTxDB(t *testing.T, opts ...Option) (path string, before int64) {
	t.Helper()
	path = filepath.Join(t.TempDir(), "db")
	db, err := Open(path, StringCodec, BytesCodec, opts...)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx[string, []byte]) error {
		return errors.Join(tx.Set("before", []byte("1")), tx.Set("doomed", []byte("1")))
	}); err != nil {
		t.Fatal(err)
	}
	before = db.walSize
	if err := db.Update(func(tx *Tx[string, []byte]) error {
		for i := range bigTxKeys {
			if err := tx.Set(fmt.Sprintf("big-%04d", i), bytes.Repeat([]byte{byte(i)}, bigTxVal)); err != nil {
				return err
			}
		}
		if _, err := tx.Delete("doomed"); err != nil {
			return err
		}
		return errors.Join(tx.Set("before", []byte("2")), tx.SetTTL("fleeting", []byte("3"), time.Hour))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	return path, before
}

func batchTestModes() map[string][]Option {
	base := []Option{WithAutoCompactDisabled(), WithSweepInterval(0), WithSyncPolicy(SyncNever)}
	return map[string][]Option{
		"plain":     base,
		"encrypted": append(slices.Clone(base), WithEncryptionKey(testKey())),
	}
}

// TestOpenLargeTransactionMemory: opening a store that one large
// transaction wrote allocates about what its data takes, not twice that,
// and gets all of it right.
func TestOpenLargeTransactionMemory(t *testing.T) {
	for mode, opts := range batchTestModes() {
		t.Run(mode, func(t *testing.T) {
			path, _ := bigTxDB(t, opts...)
			var db *DB[string, []byte]
			n := bytesAllocated(func() {
				var err error
				if db, err = Open(path, StringCodec, BytesCodec, opts...); err != nil {
					t.Fatal(err)
				}
			})
			defer db.Close()
			// Decrypting allocates a second copy of each value, one at a
			// time; that is garbage at once and was there before.
			limit := uint64(bigTx * 3 / 2)
			if mode == "encrypted" {
				limit += bigTx
			}
			if n > limit {
				t.Errorf("Open allocated %d bytes for a %d-byte transaction, want at most %d", n, bigTx, limit)
			}

			if got := db.Len(); got != bigTxKeys+2 {
				t.Errorf("%d keys, want %d", got, bigTxKeys+2)
			}
			for i := range bigTxKeys {
				if v, ok := db.Get(fmt.Sprintf("big-%04d", i)); !ok || !bytes.Equal(v, bytes.Repeat([]byte{byte(i)}, bigTxVal)) {
					t.Fatalf("key %d missing or damaged", i)
				}
			}
			if v, _ := db.Get("before"); string(v) != "2" {
				t.Errorf("before = %q, want the transaction's overwrite", v)
			}
			if db.Contains("doomed") {
				t.Error("the transaction's delete was lost")
			}
			if ttl, ok := db.TTL("fleeting"); !ok || ttl <= 0 || ttl > time.Hour {
				t.Errorf("ttl = %v, %v, want up to an hour", ttl, ok)
			}
		})
	}
}

// TestOpenLargeTransactionAliasingCodec: a codec that keeps the bytes it
// is given gets bytes of its own on the second read too
// (TestReplayAliasingCodec covers records read once).
func TestOpenLargeTransactionAliasingCodec(t *testing.T) {
	for mode, opts := range batchTestModes() {
		t.Run(mode, func(t *testing.T) {
			path, _ := bigTxDB(t, opts...)
			aliasing := Codec[[]byte]{
				Encode: BytesCodec.Encode,
				Decode: func(b []byte) ([]byte, error) { return b, nil },
			}
			db, err := Open(path, StringCodec, aliasing, opts...)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			for i := range bigTxKeys {
				if v, ok := db.Get(fmt.Sprintf("big-%04d", i)); !ok || !bytes.Equal(v, bytes.Repeat([]byte{byte(i)}, bigTxVal)) {
					t.Fatalf("key %d missing, or overwritten by a later record", i)
				}
			}
		})
	}
}

// TestOpenTornLargeTransaction: a large transaction cut off part-way, as
// by a process killed while committing it, is discarded whole without
// being held in memory, and without one of its records being decoded.
func TestOpenTornLargeTransaction(t *testing.T) {
	for mode, opts := range batchTestModes() {
		t.Run(mode, func(t *testing.T) {
			path, before := bigTxDB(t, opts...)
			whole, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.Truncate(path, whole.Size()-100); err != nil {
				t.Fatal(err)
			}
			decoded := 0
			codec := BytesCodec
			codec.Decode = func(b []byte) ([]byte, error) { decoded++; return bytes.Clone(b), nil }
			var db *DB[string, []byte]
			n := bytesAllocated(func() {
				if db, err = Open(path, StringCodec, codec, opts...); err != nil {
					t.Fatal(err)
				}
			})
			defer db.Close()
			if n > allocLimit {
				t.Errorf("Open allocated %d bytes to discard a torn transaction, want at most %d", n, allocLimit)
			}
			if decoded != 2 {
				t.Errorf("%d values decoded, want the 2 of the first transaction", decoded)
			}
			if v, _ := db.Get("before"); string(v) != "1" || db.Len() != 2 {
				t.Errorf("before = %q with %d keys, want the state before the torn transaction", v, db.Len())
			}
			if fi, err := os.Stat(path); err != nil || fi.Size() != before {
				t.Errorf("file is %d bytes (%v), want it cut back to %d", fi.Size(), err, before)
			}
		})
	}
}

// TestOpenCorruptLargeTransaction: damage inside a large transaction with
// intact records after it is corruption, not a torn tail. Open refuses
// and leaves the file alone.
func TestOpenCorruptLargeTransaction(t *testing.T) {
	for mode, opts := range batchTestModes() {
		t.Run(mode, func(t *testing.T) {
			path, before := bigTxDB(t, opts...)
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			data[before+bigTx/2] ^= 1
			if err := os.WriteFile(path, data, 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err := Open(path, StringCodec, BytesCodec, opts...); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("err = %v, want ErrCorrupt", err)
			}
			if after, err := os.ReadFile(path); err != nil || !bytes.Equal(after, data) {
				t.Errorf("the refused open changed the file (%v)", err)
			}
		})
	}
}

// BenchmarkOpenOneTx measures Open of a log that one transaction wrote,
// the shape of a bulk load that has not been compacted yet, at a small
// and a large value size (many records against many bytes). The small
// transactions case is every record in a batch that is held and applied
// in one pass.
func BenchmarkOpenOneTx(b *testing.B) {
	for _, bc := range []struct {
		name        string
		keys, perTx int
		val         int
	}{
		{"small-values", 500_000, 500_000, 40},
		{"large-values", 50_000, 50_000, 2048},
		{"small-transactions", 500_000, 100, 40},
	} {
		b.Run(bc.name, func(b *testing.B) {
			path := filepath.Join(b.TempDir(), "db")
			db, err := Open(path, StringCodec, BytesCodec, WithSyncPolicy(SyncNever), WithAutoCompactDisabled())
			if err != nil {
				b.Fatal(err)
			}
			for lo := 0; lo < bc.keys; lo += bc.perTx {
				if err := db.Update(func(tx *Tx[string, []byte]) error {
					for i := lo; i < lo+bc.perTx; i++ {
						v := make([]byte, bc.val)
						binary.LittleEndian.PutUint64(v, uint64(i))
						if err := tx.Set(fmt.Sprintf("key-%09d", i), v); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					b.Fatal(err)
				}
			}
			if err := db.Close(); err != nil {
				b.Fatal(err)
			}
			fi, err := os.Stat(path)
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(fi.Size())
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				db, err := Open(path, StringCodec, BytesCodec, WithSyncPolicy(SyncNever), WithAutoCompactDisabled())
				if err != nil {
					b.Fatal(err)
				}
				b.StopTimer()
				db.Close()
				b.StartTimer()
			}
		})
	}
}
