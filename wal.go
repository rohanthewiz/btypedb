package btypedb

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"strconv"

	"github.com/rohanthewiz/serr"
)

// The write-ahead log opens with a fixed 16-byte header:
//
//	magic    8 bytes  "btydbLOG"
//	version  4 bytes  little-endian format version (currently 1)
//	crc      4 bytes  CRC-32 (IEEE) over magic+version
//
// The header lets Open reject files that are not btypedb logs and files
// written by a newer, incompatible format revision — before the header
// existed, either mistake read as "corrupt tail at offset 0" and
// silently truncated the whole file. Files created before the header
// (magic absent) still open as legacy format-0; their next compaction
// rewrites them with a header. The whole v1 header is a compile-time
// constant, which makes a torn header write (crash during first
// creation) detectable as a strict prefix of that constant.
//
// After the header, the log is an append-only sequence of framed records:
//
//	op    1 byte   (1 = set, 2 = delete, 3 = batch header, 4 = set with TTL)
//	klen  4 bytes  little-endian
//	vlen  4 bytes  little-endian (0 for delete)
//	key   klen bytes
//	val   vlen bytes
//	crc   4 bytes  CRC-32 (IEEE) over op..val
//
// A batch header (klen 0, vlen 8, val = uint64 op count) marks the next
// N records as one atomic transaction: replay applies them all or, if
// any part is torn or corrupt, discards the whole group.
//
// A set-with-TTL record prefixes its value bytes with the absolute
// expiry deadline (8 bytes, unix nanoseconds, little-endian), so replay
// at any later time reconstructs the same expiration.
//
// A record that is truncated or fails its CRC normally marks the end of
// the valid log — the expected shape of a crash mid-append — and the
// tail past it is discarded on open. But Open first scans past the bad
// record: if any intact record follows it, the damage is *mid-file*
// (bitrot, a wrong tool writing into the log), truncating would silently
// discard good committed data, and Open refuses with ErrCorrupt instead
// (override with WithTruncateAtCorruption).

const (
	opSet    byte = 1
	opDelete byte = 2
	opBatch  byte = 3
	opSetTTL byte = 4
)

const (
	recHeaderSize = 9 // op(1) + klen(4) + vlen(4)
	recCRCSize    = 4
	ttlPrefixSize = 8       // deadline prefix on opSetTTL values
	maxPartLen    = 1 << 30 // sanity bound on klen/vlen; larger reads as corruption
)

const (
	logMagic = "btydbLOG" // first byte 'b' is outside the 1..4 op range, so a legacy log can never start with it

	// plainFormatVersion tags an unencrypted log — the original v1 layout
	// (magic|version|crc, 16 bytes). encFormatVersion tags an encrypted log,
	// whose header additionally carries the cipher flags and a key-check
	// value (see walCipher.header in encrypt.go). logFormatVersion is the
	// highest version this build understands; a file numbered above it is
	// refused with ErrNewerFormat — which is precisely how an older,
	// encryption-unaware binary (whose logFormatVersion is still 1) rejects
	// an encrypted v2 file.
	plainFormatVersion = 1
	encFormatVersion   = 2
	logFormatVersion   = 2

	logHeaderSize   = 16 // v1: magic(8) + version(4) + crc(4)
	logHeaderSizeV2 = 44 // v2: magic(8) + version(4) + flags(4) + kcv(24) + crc(4)
)

// logHeader returns the header for a freshly written log file. For the
// current version every byte is deterministic, so callers compare
// against it directly to detect torn header writes.
func logHeader() []byte {
	h := make([]byte, 0, logHeaderSize)
	h = append(h, logMagic...)
	h = binary.LittleEndian.AppendUint32(h, plainFormatVersion)
	return binary.LittleEndian.AppendUint32(h, crc32.ChecksumIEEE(h))
}

// prepareHeader classifies the just-opened log file by its header and
// returns the offset where records begin. wc carries the caller's
// encryption configuration (nil = open as plaintext) and decides which
// header the file is expected to have.
//
// An empty file gets the appropriate header (v1 plaintext, or v2 encrypted
// when a key was supplied) written and synced before any record can follow
// it, so a headerless-but-nonempty new-format file can never exist. A strict
// prefix of the header image we would write means the creating process
// crashed between writing the header and syncing it — no record was ever
// acknowledged, so start the file over. Anything that does not open with the
// magic is a legacy pre-header log whose records start at offset 0.
//
// The header also reconciles the file's encryption state with the caller's
// key, failing fast — before any record is read — with ErrKeyRequired (an
// encrypted file opened without a key), ErrNotEncrypted (a plaintext file
// opened with a key), ErrCipherMismatch (cipher/scope disagreement), or
// ErrWrongKey (the header's key-check value does not match the supplied key).
func prepareHeader(f logfile, wc *walCipher) (dataStart int64, err error) {
	fi, err := f.Stat()
	if err != nil {
		return 0, serr.Wrap(err, "op", "stat log")
	}
	size := fi.Size()
	expected := headerFor(wc) // the image WE would write for this config
	hdrSize := int64(len(expected))

	writeFresh := func() (int64, error) {
		if err := f.Truncate(0); err != nil {
			return 0, serr.Wrap(err, "op", "reset torn log header")
		}
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return 0, serr.Wrap(err, "op", "seek for log header")
		}
		if _, err := f.Write(expected); err != nil {
			return 0, serr.Wrap(err, "op", "write log header")
		}
		if err := f.Sync(); err != nil {
			return 0, serr.Wrap(err, "op", "sync log header")
		}
		return hdrSize, nil
	}

	if size == 0 {
		return writeFresh()
	}

	// Read up to a full v2 header so we can classify either format.
	got := make([]byte, min(size, int64(logHeaderSizeV2)))
	if _, err := f.ReadAt(got, 0); err != nil {
		return 0, serr.Wrap(err, "op", "read log header")
	}

	// A strict prefix of exactly what we would write, with nothing after it:
	// the header write tore during first creation and nothing was ever live.
	if size < hdrSize && bytes.Equal(got, expected[:size]) {
		return writeFresh()
	}

	// Shorter than a v1 prefix, or not opening with the magic → legacy
	// pre-header log, records at offset 0. A key cannot open a plaintext file.
	if size < logHeaderSize || !bytes.Equal(got[:len(logMagic)], []byte(logMagic)) {
		if wc != nil {
			return 0, serr.Wrap(ErrNotEncrypted, "state", "database is not encrypted but an encryption key was supplied")
		}
		return 0, nil
	}

	// The 16-byte compatibility prefix — magic(8) | version(4) | crc(4) over
	// the first 12 — is identical in every format, so the checksum is
	// validated the same way for v1 and v2, and BEFORE the version is trusted.
	// A bad checksum is a torn or junk header (a crash during creation with
	// sector junk past the tear), never a "newer format": no record ever
	// existed (the header is synced before the first record), unless an intact
	// record survives past it, which means mid-file corruption instead.
	if crc32.ChecksumIEEE(got[:12]) != binary.LittleEndian.Uint32(got[12:16]) {
		rest, err := io.ReadAll(io.NewSectionReader(f, logHeaderSize, size-logHeaderSize))
		if err != nil {
			return 0, serr.Wrap(err, "op", "read past corrupt header")
		}
		if _, found := scanForRecord(rest); found {
			return 0, serr.Wrap(ErrCorrupt, "state", "log header failed its checksum")
		}
		return writeFresh()
	}

	// Prefix checksum good: the version field is trustworthy.
	version := binary.LittleEndian.Uint32(got[8:12])
	if version > logFormatVersion {
		return 0, serr.Wrap(ErrNewerFormat,
			"fileVersion", itoa(int(version)), "supported", itoa(logFormatVersion))
	}
	fileEncrypted := version >= encFormatVersion
	switch {
	case fileEncrypted && wc == nil:
		return 0, serr.Wrap(ErrKeyRequired, "state", "database is encrypted but no encryption key was supplied")
	case !fileEncrypted && wc != nil:
		return 0, serr.Wrap(ErrNotEncrypted, "state", "database is not encrypted but an encryption key was supplied")
	}
	if !fileEncrypted {
		return logHeaderSize, nil // v1: records begin right after the prefix
	}

	// Encrypted (v2): flags and the KCV trail the compatibility prefix.
	if size < logHeaderSizeV2 {
		// A valid prefix but the v2 header is incomplete. Records can only
		// begin at logHeaderSizeV2, so nothing was ever live → torn creation.
		return writeFresh()
	}
	// flags and KCV are deterministic in the key, so an exact compare against
	// the image we would write proves both the cipher/scope configuration and
	// the key itself before any record is touched.
	if !bytes.Equal(got[hdrFlagsOffset:hdrKCVOffset], expected[hdrFlagsOffset:hdrKCVOffset]) {
		return 0, serr.Wrap(ErrCipherMismatch, "state", "encryption cipher or scope does not match the database header")
	}
	if !bytes.Equal(got[hdrKCVOffset:logHeaderSizeV2], expected[hdrKCVOffset:logHeaderSizeV2]) {
		return 0, serr.Wrap(ErrWrongKey, "state", "encryption key does not match the database")
	}
	return logHeaderSizeV2, nil
}

// prependDeadline returns val prefixed with the encoded expiry deadline,
// forming the value payload of an opSetTTL record.
func prependDeadline(deadline int64, val []byte) []byte {
	out := make([]byte, ttlPrefixSize+len(val))
	binary.LittleEndian.PutUint64(out, uint64(deadline))
	copy(out[ttlPrefixSize:], val)
	return out
}

// appendRecord appends one framed record to dst and returns the extended slice.
func appendRecord(dst []byte, op byte, key, val []byte) []byte {
	start := len(dst)
	var hdr [recHeaderSize]byte
	hdr[0] = op
	binary.LittleEndian.PutUint32(hdr[1:5], uint32(len(key)))
	binary.LittleEndian.PutUint32(hdr[5:9], uint32(len(val)))
	dst = append(dst, hdr[:]...)
	dst = append(dst, key...)
	dst = append(dst, val...)
	return binary.LittleEndian.AppendUint32(dst, crc32.ChecksumIEEE(dst[start:]))
}

// walRecord is one decoded log entry.
type walRecord struct {
	op  byte
	key []byte
	val []byte
}

// readRecord reads one framed record. ok is false at clean EOF and on a
// torn or corrupt record — the caller treats both as end-of-valid-log.
// err is reserved for real I/O failures.
//
// scratch, when non-nil, is a buffer the record's body is read into
// (grown as needed) instead of a fresh allocation; the returned record's
// key and val then alias it and are valid only until the next call with
// the same scratch.
func readRecord(br *bufio.Reader, scratch *[]byte) (rec walRecord, size int64, ok bool, err error) {
	var hdr [recHeaderSize]byte
	if _, e := io.ReadFull(br, hdr[:]); e != nil {
		if errors.Is(e, io.EOF) || errors.Is(e, io.ErrUnexpectedEOF) {
			return rec, 0, false, nil // clean end, or torn header
		}
		return rec, 0, false, serr.Wrap(e, "phase", "read record header")
	}
	op := hdr[0]
	klen := int64(binary.LittleEndian.Uint32(hdr[1:5]))
	vlen := int64(binary.LittleEndian.Uint32(hdr[5:9]))
	if op < opSet || op > opSetTTL || klen > maxPartLen || vlen > maxPartLen {
		return rec, 0, false, nil // corrupt
	}

	// The lengths are untrusted until the CRC passes, and a 9-byte header
	// can claim up to 2 GiB. readBody grows the buffer only as bytes
	// actually arrive, so a header promising more than the file holds
	// costs about what the file holds, not what the header claims.
	var body []byte
	var e error
	if scratch != nil {
		body, e = readBody(br, *scratch, int(klen+vlen+recCRCSize))
		*scratch = body // keep any growth for the next record
	} else {
		body, e = readBody(br, nil, int(klen+vlen+recCRCSize))
	}
	if e != nil {
		if errors.Is(e, io.EOF) || errors.Is(e, io.ErrUnexpectedEOF) {
			return rec, 0, false, nil // torn body
		}
		return rec, 0, false, serr.Wrap(e, "phase", "read record body")
	}

	// The CRC covers header and body; crc32.Update chains over the two
	// without the heap-allocated hash.Hash32 a NewIEEE digest costs per
	// record.
	wantCRC := binary.LittleEndian.Uint32(body[klen+vlen:])
	crc := crc32.Update(crc32.Update(0, crc32.IEEETable, hdr[:]), crc32.IEEETable, body[:klen+vlen])
	if crc != wantCRC {
		return rec, 0, false, nil // corrupt
	}

	rec = walRecord{op: op, key: body[:klen], val: body[klen : klen+vlen]}
	return rec, recHeaderSize + klen + vlen + recCRCSize, true, nil
}

// bodyReadStep is the most readBody will allocate ahead of the bytes it
// has actually read. Records up to this size, which is nearly all of
// them, are still read with one allocation sized up front.
const bodyReadStep = 1 << 20

// readBody reads exactly n bytes from br and returns them as buf[:n],
// reusing buf's capacity when it is large enough. On a short stream it
// returns io.EOF or io.ErrUnexpectedEOF the way io.ReadFull does.
//
// n comes from a record header that has not been CRC-checked yet, so it
// cannot be trusted to size an allocation. Up to bodyReadStep it is
// allocated up front, as before. Past that, the buffer grows in
// doubling steps as data arrives:
//
//	claimed n:  |------------------------------- 2 GiB --------------------------|
//	on disk:    |-- 40 B --| EOF
//	allocated:  |-- 1 MiB step --|      (old code: the full 2 GiB, zeroed)
//
// so the total allocated is bounded by about twice the bytes that really
// exist, plus one step. A genuine large record pays for log2(n/step)
// extra copies, which is noise next to reading and CRC-checking n bytes.
func readBody(br *bufio.Reader, buf []byte, n int) ([]byte, error) {
	if cap(buf) < n && n <= bodyReadStep {
		// Small record: one allocation. A reused buffer at least doubles
		// so a run of slowly growing records does not reallocate each
		// time; that capacity was earned by records already read.
		buf = make([]byte, 0, max(n, 2*cap(buf)))
	}
	if cap(buf) >= n {
		buf = buf[:n]
		_, err := io.ReadFull(br, buf)
		return buf, err
	}

	// Large claimed length: fill what capacity we have, then grow by at
	// most doubling (never past n) each time it is full. Every allocation
	// is therefore backed by bytes already read, except the first step.
	buf = buf[:0]
	for len(buf) < n {
		if len(buf) == cap(buf) {
			grown := make([]byte, len(buf), min(n, max(2*cap(buf), bodyReadStep)))
			copy(grown, buf)
			buf = grown
		}
		m, err := io.ReadFull(br, buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+m]
		if err != nil {
			// A zero-byte read on a later step reports io.EOF rather than
			// io.ErrUnexpectedEOF; the caller treats both as a torn body.
			return buf, err
		}
	}
	return buf, nil
}

// maxHeldBatch is replayLog's holdLimit: the most of one batch that
// replay keeps in memory while it checks the rest. Nearly every
// transaction is far smaller and is read once, at no extra cost.
//
// Reading a larger one twice is for memory, not speed. Opening a log that
// one transaction wrote allocates less than half of what it did. It is
// about 10% faster with small values, where holding costs an allocation
// per record, and 25% slower (8 ms per 100 MB) with 2 KB ones, where
// checksumming the bytes again costs more than that.
const maxHeldBatch = 1 << 20

// replayLog streams records from r, invoking apply for each valid one.
// Records following a batch header are applied only if the whole batch
// is intact, keeping multi-op transactions atomic across a crash.
//
// validLen is the offset just past the last applied record or batch —
// the point the file may safely be truncated to. parsedLen (>= validLen)
// is the offset just past the last record that framed and CRC-checked
// correctly, even if it was discarded as part of an incomplete trailing
// batch; the caller scans *from there* when deciding whether the
// unparseable remainder is a torn tail or mid-file corruption (scanning
// from validLen would misread a torn batch's own intact members as
// "good data after the corruption"). A torn or corrupt record ends
// replay without error. An apply failure (e.g. codec mismatch) is
// returned as a hard error since the data itself is intact.
//
// reuse lets records be read into one buffer shared by all of them;
// apply must then not retain a record's bytes, which the next record
// overwrites. Members of a held batch (below) keep their own bytes
// either way.
//
// A batch cannot be applied until its last member has been seen intact.
// Up to holdLimit bytes of it are held in memory for that. A larger one
// is read twice instead:
//
//	≤ holdLimit   read, check, hold ─────────────▶ apply what is held
//	> holdLimit   read, check, drop ──▶ section ─▶ read again, applying
//	                                               each record as it comes
//
// Holding a large batch cost as much memory again as the data in it, on
// top of what apply then built, and only for as long as Open ran: a
// store loaded in one transaction needed twice its size to open. It
// also came before the first apply, so a codec watching the memory it
// decodes into (bytdb does, to refuse a store that does not fit) learned
// of it too late. And a torn batch, which is what a process killed for
// memory in the middle of a large commit leaves, was read into memory
// only to be discarded.
//
// section returns a reader over the n bytes of the log at off, both
// counted as this function's results are, from where r starts. It must
// not disturb r.
func replayLog(r io.Reader, section func(off, n int64) io.Reader, holdLimit int64, reuse bool, apply func(rec walRecord) error) (validLen, parsedLen int64, err error) {
	br := bufio.NewReaderSize(r, 1<<20)
	var off, parsed int64
	var scratch *[]byte
	if reuse {
		scratch = new([]byte)
	}
	// For batch members that are only being checked. Nothing sees their
	// bytes, so this one is shared whatever reuse says.
	var checked []byte
	var again *bufio.Reader // for second reads; made for the first of them
	for {
		rec, size, ok, err := readRecord(br, scratch)
		if err != nil {
			return off, parsed, err
		}
		if !ok {
			return off, parsed, nil
		}

		if rec.op != opBatch {
			if err := apply(rec); err != nil {
				return off, parsed, serr.Wrap(err, "phase", "apply record", "offset", itoa64(off))
			}
			off += size
			parsed = off
			continue
		}

		// Batch: check the group, applying only if fully intact.
		if len(rec.val) != 8 {
			// CRC-valid header with a malformed count: count past it as
			// parsed (its bytes are intact) but stop applying here.
			parsed = off + size
			return off, parsed, nil
		}
		n := binary.LittleEndian.Uint64(rec.val)
		batch := make([]walRecord, 0, min(n, 1024))
		held := true // batch has every member so far
		total := size
		parsed = off + size
		intact := true
		for range n {
			into := &checked
			if held {
				into = nil // a held member needs bytes of its own
			}
			brec, bsize, bok, berr := readRecord(br, into)
			if berr != nil {
				return off, parsed, berr
			}
			if !bok {
				intact = false
				break
			}
			if brec.op == opBatch {
				// A batch header where a member belongs means the group's
				// count never got satisfied yet the log kept going — that
				// cannot come from a crash (writes stop at the tear), so
				// leave parsed *before* this header: the caller's scan will
				// see it as an intact record after the damage and refuse.
				intact = false
				break
			}
			total += bsize
			parsed += bsize
			if held && total-size > holdLimit {
				batch, held = nil, false
			}
			if held {
				batch = append(batch, brec)
			}
		}
		if !intact {
			return off, parsed, nil // torn mid-batch: discard the whole group
		}
		for _, brec := range batch {
			if err := apply(brec); err != nil {
				return off, parsed, serr.Wrap(err, "phase", "apply batch record", "offset", itoa64(off))
			}
		}
		if !held {
			sec := section(off+size, total-size)
			if again == nil {
				again = bufio.NewReaderSize(sec, 1<<20)
			} else {
				again.Reset(sec)
			}
			for range n {
				brec, _, bok, berr := readRecord(again, scratch)
				if berr != nil {
					return off, parsed, berr
				}
				if !bok {
					// Intact a moment ago. This is not a torn tail to be
					// cut off: part of the batch has been applied, and the
					// file or the disk under it is changing, so fail the
					// open and leave the file alone.
					return off, parsed, serr.New("batch read back differently the second time",
						"offset", itoa64(off))
				}
				if err := apply(brec); err != nil {
					return off, parsed, serr.Wrap(err, "phase", "apply batch record", "offset", itoa64(off))
				}
			}
		}
		off += total
		parsed = off
	}
}

// scanForRecord reports whether an intact framed record begins at any
// byte offset in data, returning the offset of the first one. It is the
// torn-tail vs mid-file-corruption discriminator: a crash tears the
// *end* of the log, so nothing parseable follows the damage; if a whole
// record survives past it, truncating there would discard committed
// data. Trying every byte offset re-synchronizes framing no matter how
// the corruption shifted record boundaries, and a false positive on
// random garbage needs a CRC-32 collision on plausible framing —
// vanishingly unlikely.
func scanForRecord(data []byte) (off int64, found bool) {
	const minRec = int64(recHeaderSize + recCRCSize)
	for i := int64(0); i+minRec <= int64(len(data)); i++ {
		op := data[i]
		if op < opSet || op > opSetTTL {
			continue
		}
		klen := int64(binary.LittleEndian.Uint32(data[i+1 : i+5]))
		vlen := int64(binary.LittleEndian.Uint32(data[i+5 : i+9]))
		if klen > maxPartLen || vlen > maxPartLen {
			continue
		}
		end := i + recHeaderSize + klen + vlen
		if end+recCRCSize > int64(len(data)) {
			continue
		}
		if crc32.ChecksumIEEE(data[i:end]) == binary.LittleEndian.Uint32(data[end:end+recCRCSize]) {
			return i, true
		}
	}
	return 0, false
}

func itoa(n int) string     { return strconv.Itoa(n) }
func itoa64(n int64) string { return strconv.FormatInt(n, 10) }
