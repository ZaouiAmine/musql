package engine

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/samyfodil/musql/internal/filelock"
	"github.com/samyfodil/musql/internal/fsio"
	"github.com/samyfodil/musql/internal/mmapfile"
)

// A COMPACTION BUILT AHEAD. A compaction rewrites the file, and the commit that
// crossed compactionThreshold did all of it: 5 to 9 s of one commit for a
// 360 MB pair. For a pair of mergeAheadMin or more that commit only starts the
// rewrite, on a goroutine that reads the published pair and writes a file of
// its own beside it, and a later commit swaps the finished file in.
//
// Commits go on meanwhile, so the swap replaces two files: the new segment
// file, and a new delta that names it and holds the batches committed since
// the build began. No rename replaces two files, so a crash may fall between
// them. In order:
//
//  1. the new file, synced, takes the name <path>.next;
//  2. the new delta, synced, is renamed over the delta;
//  3. <path>.next is renamed over the file.
//
// Before 2 the old pair is whole and .next is garbage. After 3 the new pair is.
// Between them the delta names a file newer than the one beside it, which was
// always refused (errDeltaNotForThisFile), and the next recovery finds that
// file in .next and does 3 (finishSwap). A build that does not know .next
// refuses the pair: an error, never the old file without its log.
//
// The swap runs as every replacement does: under the writer byte and the pin,
// between a record of "unknown" and the new one, so no reader sees a step of it.

const (
	// segMergeByte is held exclusive while a file is built ahead, by whoever
	// builds it, and while leftovers are removed (removeLeftovers).
	segMergeByte = 5

	segNextSuffix = ".next"

	// mergeAheadHeld is how many thresholds the log may reach before a commit
	// waits for the build: four quarters of the file, so a writer faster than
	// the build doubles the pair and no more.
	mergeAheadHeld = 4
)

// mergeAheadMin is the pair size from which a compaction is built ahead: a
// smaller one takes a commit under half a second.
var mergeAheadMin int64 = 32 << 20

// mergeAheadWanted is false where a file another handle has open cannot be
// renamed over, so step 3 could fail for as long as a reader keeps the file
// mapped, and on js/wasm, which has one thread.
const mergeAheadWanted = runtime.GOOS != "windows" && runtime.GOOS != "js"

var errMergeStopped = errors.New("engine: compaction stopped")

// mergeAhead is one file being built, or built and waiting for its swap.
type mergeAhead struct {
	lf   *os.File // holds segMergeByte
	from pubRecord
	stop atomic.Bool
	done chan struct{}

	// Set before done is closed.
	tmp        string
	err        error
	ctr, pages uint32
}

// mergesAhead is this process's builds and its sessions on each file: any of
// them may swap a build in, and the last to leave stops it.
var mergesAhead struct {
	sync.Mutex
	sessions map[string]int
	builds   map[string]*mergeAhead
}

func mergeKey(segPath string) string {
	if abs, err := filepath.Abs(segPath); err == nil {
		return abs
	}
	return segPath
}

func joinMerges(segPath string) {
	m, k := &mergesAhead, mergeKey(segPath)
	m.Lock()
	defer m.Unlock()
	if m.sessions == nil {
		m.sessions, m.builds = map[string]int{}, map[string]*mergeAhead{}
	}
	m.sessions[k]++
}

func leaveMerges(segPath string) {
	m, k := &mergesAhead, mergeKey(segPath)
	m.Lock()
	var b *mergeAhead
	if m.sessions[k]--; m.sessions[k] <= 0 {
		b = m.builds[k]
		delete(m.sessions, k)
		delete(m.builds, k)
	}
	m.Unlock()
	if b != nil {
		b.stop.Store(true)
		<-b.done
		b.discard()
	}
}

func (b *mergeAhead) discard() {
	if b.tmp != "" {
		os.Remove(b.tmp)
	}
	b.lf.Close()
}

// buildsAhead reports whether a pair of size bytes is compacted ahead.
func (n *Session) buildsAhead(size int64) bool {
	return mergeAheadWanted && size >= mergeAheadMin && n.pubFile && n.commitF != nil && !n.DB.inMemory && n.maxSize == 0
}

// compactAhead is compactIfWorthIt's compaction for a pair large enough to be
// built ahead: it starts the build, or swaps in a finished one. handled is
// false where the caller compacts the pair itself. The writer byte is held on
// n.commitF.
func (n *Session) compactAhead(segSize, logSize, threshold int64) (end int64, did, handled bool) {
	if !mergeAheadWanted {
		return 0, false, false
	}
	k := mergeKey(n.segPath)
	mergesAhead.Lock()
	b := mergesAhead.builds[k]
	mergesAhead.Unlock()
	if b == nil {
		if logSize < threshold || logSize >= mergeAheadHeld*threshold || !n.buildsAhead(segSize+logSize) {
			return 0, false, false
		}
		b = startMergeAhead(n.segPath)
		if b == nil {
			return 0, false, true // another process is building one
		}
		mergesAhead.Lock()
		mergesAhead.builds[k] = b
		mergesAhead.Unlock()
		return 0, false, true
	}
	if logSize < mergeAheadHeld*threshold {
		select {
		case <-b.done:
		default:
			return 0, false, true
		}
	}
	<-b.done
	err := b.err
	if err == nil {
		end, err = n.swapAhead(b)
		if errors.Is(err, ErrBusy) {
			return 0, false, true // a reader is opening the files: the next commit tries again
		}
	}
	mergesAhead.Lock()
	if mergesAhead.builds[k] == b {
		delete(mergesAhead.builds, k)
	}
	mergesAhead.Unlock()
	b.discard()
	return end, err == nil, true
}

// startMergeAhead starts building segPath's compacted file, nil where another
// process is or the pair cannot be read. The caller holds the writer byte.
func startMergeAhead(segPath string) *mergeAhead {
	lf, err := openSegmentLockFile(segPath)
	if err != nil {
		return nil
	}
	if ok, err := filelock.LockRange(lf, segMergeByte, 1, true); err != nil || !ok {
		lf.Close()
		return nil
	}
	removeLeftovers(segPath)
	b := &mergeAhead{lf: lf, done: make(chan struct{})}
	var f *SegmentFile
	var dm *mmapfile.File
	if err := heldPub(segPath, lf, func(lim deltaLimit) error {
		var err error
		if f, err = OpenSegmentFile(segPath); err != nil {
			return err
		}
		if dm, err = mmapfile.Open(segDeltaPath(segPath)); err == nil {
			_, err = lim.cut(f, dm.Data())
		}
		if v, _, _, ok := deltaHeader(dmData(dm)); err == nil && (!ok || v != segDeltaVersion || f.version < segPubVersion) {
			err = errMergeStopped // its batches are not this version's to copy
		}
		if err != nil {
			f.Close()
			if dm != nil {
				dm.Close()
			}
		}
		b.from = lim.rec
		return err
	}); err != nil {
		lf.Close()
		return nil
	}
	go func() {
		defer close(b.done)
		defer dm.Close()
		st, err := replayPublished(f, dm.Data(), deltaLimit{rec: b.from, ok: true}, f.committedRows())
		if err == nil {
			err = f.applyDeltaCatalog(st.catalog)
		}
		if err != nil {
			f.Close()
			b.err = err
			return
		}
		b.ctr, b.pages = st.endCtr, st.endPages
		b.tmp, b.err = writeCompacted(segPath, f, st, &b.stop)
	}()
	return b
}

func dmData(m *mmapfile.File) []byte {
	if m == nil {
		return nil
	}
	return m.Data()
}

// mergeSwapHookForTest, when set, runs before each rename of a swap (steps 1
// to 3 above) and can fail it there, leaving what a crash would.
var mergeSwapHookForTest func(step int) error

func mergeSwapStep(step int) error {
	if mergeSwapHookForTest != nil {
		return mergeSwapHookForTest(step)
	}
	return nil
}

// swapAhead replaces the pair with b's file and a delta of the batches
// committed since b began, and reports where that delta ends.
func (n *Session) swapAhead(b *mergeAhead) (int64, error) {
	segPath, dpath := n.segPath, segDeltaPath(n.segPath)
	cur, ok := readPub(n.commitF)
	if !ok || cur.gen != b.from.gen || cur.end < b.from.end || cur.baseCtr != b.from.baseCtr || cur.basePages != b.from.basePages {
		return 0, errMergeStopped // the files were replaced since
	}
	dm, err := mmapfile.Open(dpath)
	if err != nil {
		return 0, err
	}
	defer dm.Close()
	if int64(len(dm.Data())) < cur.end || !pubEndsAt(dpath, cur) {
		return 0, errMergeStopped
	}
	log, cksum, err := rechainBatches(segDeltaHeader(b.ctr, b.pages), dm.Data()[b.from.end:cur.end])
	if err != nil {
		return 0, err
	}
	fi, err := os.Stat(b.tmp)
	if err != nil {
		return 0, err
	}
	dtmp, err := os.CreateTemp(filepath.Dir(segPath), filepath.Base(segPath)+".delta-*")
	if err != nil {
		return 0, err
	}
	defer os.Remove(dtmp.Name()) // a no-op once the rename has taken it
	err = writeZeroTail(dtmp, log, deltaTailSize(fi.Size()))
	if cerr := dtmp.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return 0, err
	}
	next := segPath + segNextSuffix
	if b.tmp != next {
		if err := mergeSwapStep(1); err != nil {
			return 0, err
		}
		if err := fsio.Rename(b.tmp, next); err != nil {
			return 0, err
		}
		b.tmp = next
	}
	if err := syncDir(segPath); err != nil {
		return 0, err
	}
	endChange, err := segChangeBeginOn(segPath, n.commitF)
	if err != nil {
		return 0, err
	}
	defer endChange()
	rec := pubRecord{endCtr: cur.endCtr, endPages: cur.endPages, baseCtr: b.ctr, basePages: b.pages}
	if cur.end > b.from.end {
		rec.end, rec.cksum = int64(len(log)), cksum
	}
	err = n.replacePair(0, false, &rec, func() error {
		if err := mergeSwapStep(2); err != nil {
			return err
		}
		if err := fsio.Rename(dtmp.Name(), dpath); err != nil {
			return err
		}
		b.tmp = "" // .next is part of the state from here: finishSwap's to take
		if err := syncDir(segPath); err != nil {
			return err
		}
		if err := mergeSwapStep(3); err != nil {
			return err
		}
		if err := fsio.Rename(next, segPath); err != nil {
			return err
		}
		return syncDir(segPath)
	})
	return int64(len(log)), err
}

// rechainBatches is hdr followed by batches, whole batches of a log of this
// version, each one's checksum chained from its place after hdr.
func rechainBatches(hdr, batches []byte) (log []byte, cksum uint64, err error) {
	log = append(make([]byte, 0, len(hdr)+len(batches)), hdr...)
	cksum = binary.LittleEndian.Uint64(hdr[24:])
	w := segDeltaLenWidth(segDeltaVersion)
	for len(batches) > 0 {
		if int64(len(batches)) < w+segDeltaTrailerSz {
			return nil, 0, errMergeStopped
		}
		var n int64
		if w == 4 {
			n = int64(binary.LittleEndian.Uint32(batches))
		} else {
			n = int64(binary.LittleEndian.Uint64(batches))
		}
		size := w + n + segDeltaTrailerSz
		if n <= 0 || size < n || size > int64(len(batches)) {
			return nil, 0, errMergeStopped
		}
		at := len(log)
		log = append(log, batches[:size]...)
		cksum = segDeltaChecksum(segDeltaVersion, log[at:len(log)-8], cksum)
		binary.LittleEndian.PutUint64(log[len(log)-8:], cksum)
		batches = batches[size:]
	}
	return log, cksum, nil
}

// finishSwap completes a swap a crash cut between its two renames: the delta
// names a file newer than segPath's, and .next is that file. The caller holds
// the writer byte.
func finishSwap(segPath string, ctr, pages uint32) (bool, error) {
	f, err := os.Open(segDeltaPath(segPath))
	if err != nil {
		return false, nil // no delta to name one; a reader finds any other error itself
	}
	var hdr [segDeltaHdrSize]byte
	n, _ := fsio.ReadAt(f, hdr[:], 0)
	f.Close()
	_, dctr, dpages, ok := deltaHeader(hdr[:n])
	if !ok || dctr <= ctr {
		return false, nil
	}
	next := segPath + segNextSuffix
	if v, nctr, npages, err := segHead(next); err != nil || v < segPubVersion || nctr != dctr || npages != dpages {
		return false, nil
	}
	if err := fsio.Rename(next, segPath); err != nil {
		return false, err
	}
	return true, syncDir(segPath)
}

// removeLeftovers removes the files a crash left beside segPath: a rewrite's
// scratch and its output, up to a whole database each. Every one is made under
// the writer byte or the merge byte, and the caller holds both, so none is in
// use. The pair was recovered since, so a .next is no part of it.
func removeLeftovers(segPath string) {
	if v, ctr, pages, err := segHead(segPath); err != nil || v < segPubVersion {
		return
	} else if done, err := finishSwap(segPath, ctr, pages); done || err != nil {
		return
	}
	dir, base := filepath.Split(segPath)
	if dir == "" {
		dir = "."
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		rest, ok := strings.CutPrefix(e.Name(), base)
		if !ok || !e.Type().IsRegular() {
			continue
		}
		stale := rest == segNextSuffix
		for _, kind := range []string{".segments-", ".compact-", ".ddl-", ".delta-"} {
			digits, ok := strings.CutPrefix(rest, kind)
			stale = stale || ok && digits != "" && strings.Trim(digits, "0123456789") == ""
		}
		if stale {
			os.Remove(filepath.Join(dir, e.Name()))
		}
	}
}

// removeLeftoversHeld is removeLeftovers for a rewrite holding the writer byte
// on lf, unless a file is being built ahead.
func removeLeftoversHeld(segPath string, lf *os.File) {
	if lf == nil {
		return
	}
	if ok, err := filelock.LockRange(lf, segMergeByte, 1, true); err != nil || !ok {
		return
	}
	removeLeftovers(segPath)
	releaseLock(lf, segMergeByte, 1)
}
