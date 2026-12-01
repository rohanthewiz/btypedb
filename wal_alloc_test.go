package btypedb

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// allocLimit is the most a test below lets one Open or readRecord call
// allocate. Real work on these tiny files is a few hundred KiB (the 1 MiB
// bufio reader dominates); the regression being guarded against allocated
// klen+vlen up front, which a 9-byte header can push to 2 GiB.
const allocLimit = 16 << 20

// bytesAllocated reports how many heap bytes fn allocates. TotalAlloc is
// monotonic and process-wide, so the tests using it do not run in parallel.
func bytesAllocated(fn func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// hugeRecordHeader is a record header whose lengths are each at the
// maxPartLen bound — accepted by the length sanity check, yet claiming a
// 2 GiB body that is not on disk.
func hugeRecordHeader(op byte) []byte {
	var hdr [recHeaderSize]byte
	hdr[0] = op
	binary.LittleEndian.PutUint32(hdr[1:5], maxPartLen)
	binary.LittleEndian.PutUint32(hdr[5:9], maxPartLen)
	return hdr[:]
}

// TestReadRecordClaimedLengthPastEOF pins that a header promising more
// bytes than the stream holds is a torn record (ok=false, no error) and is
// detected without allocating the claimed size. FuzzOpenEncryptedFile hit
// this in nightly CI: every such input made a fuzz worker allocate 2 GiB,
// and four workers on a 16 GiB runner stalled the job until it was killed.
func TestReadRecordClaimedLengthPastEOF(t *testing.T) {
	for _, reuse := range []bool{false, true} {
		var scratch *[]byte
		if reuse {
			scratch = new([]byte)
		}
		data := append(hugeRecordHeader(opSet), "only a few body bytes"...)
		var ok bool
		var err error
		n := bytesAllocated(func() {
			br := bufio.NewReaderSize(bytes.NewReader(data), 64)
			_, _, ok, err = readRecord(br, scratch)
		})
		if err != nil || ok {
			t.Fatalf("reuse=%v: got ok=%v err=%v, want a torn record", reuse, ok, err)
		}
		if n > allocLimit {
			t.Fatalf("reuse=%v: readRecord allocated %d bytes for a %d-byte stream", reuse, n, len(data))
		}
	}
}

// TestReadRecordLargeBodyStillReads guards the other side of the fix: a
// genuine record larger than any single growth step must still decode
// byte-for-byte, so the incremental read cannot have dropped or reordered
// anything.
func TestReadRecordLargeBodyStillReads(t *testing.T) {
	key := bytes.Repeat([]byte("k"), 3<<20+17) // spans several growth steps
	val := bytes.Repeat([]byte{0x5A, 0xC3}, 5<<20+3)
	data := appendRecord(nil, opSet, key, val)
	for _, reuse := range []bool{false, true} {
		var scratch *[]byte
		if reuse {
			scratch = new([]byte)
		}
		rec, size, ok, err := readRecord(bufio.NewReaderSize(bytes.NewReader(data), 4096), scratch)
		if err != nil || !ok {
			t.Fatalf("reuse=%v: ok=%v err=%v", reuse, ok, err)
		}
		if size != int64(len(data)) || !bytes.Equal(rec.key, key) || !bytes.Equal(rec.val, val) {
			t.Fatalf("reuse=%v: record did not round-trip (size %d, want %d)", reuse, size, len(data))
		}
	}
}

// TestOpenTornHugeRecordTail is the end-to-end shape of the nightly fuzz
// failure: an intact database followed by a header claiming a 2 GiB
// record (standalone, or as a batch member). Open must treat it as a
// torn tail — keep the committed data, truncate the junk — and stay
// within a small allocation budget, encrypted or not.
func TestOpenTornHugeRecordTail(t *testing.T) {
	batchHeader := appendRecord(nil, opBatch, nil, binary.LittleEndian.AppendUint64(nil, 2))
	tails := map[string][]byte{
		"standalone":   hugeRecordHeader(opSet),
		"batch-member": append(batchHeader, hugeRecordHeader(opSet)...),
	}
	for _, encrypted := range []bool{false, true} {
		for name, tail := range tails {
			opts := []Option{WithAutoCompactDisabled(), WithSweepInterval(0)}
			if encrypted {
				opts = append(opts, WithEncryptionKey(testKey()))
			}
			path := filepath.Join(t.TempDir(), "db")
			db, err := Open(path, StringCodec, StringCodec, opts...)
			if err != nil {
				t.Fatal(err)
			}
			if err := db.Set("k", "v"); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			intact, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, append(intact, tail...), 0o644); err != nil {
				t.Fatal(err)
			}

			var openErr error
			n := bytesAllocated(func() {
				db, openErr = Open(path, StringCodec, StringCodec, opts...)
			})
			if openErr != nil {
				t.Fatalf("encrypted=%v %s: Open: %v", encrypted, name, openErr)
			}
			got, ok := db.Get("k")
			db.Close()
			if !ok || got != "v" {
				t.Fatalf("encrypted=%v %s: committed key lost: %q %v", encrypted, name, got, ok)
			}
			if n > allocLimit {
				t.Fatalf("encrypted=%v %s: Open allocated %d bytes for a %d-byte file",
					encrypted, name, n, len(intact)+len(tail))
			}
			if after, _ := os.ReadFile(path); !bytes.Equal(after, intact) {
				t.Fatalf("encrypted=%v %s: torn tail not truncated (%d bytes, want %d)",
					encrypted, name, len(after), len(intact))
			}
		}
	}
}
