package engine

import (
	"encoding/binary"
	"fmt"
	"iter"
	"maps"
	"slices"
)

// deltaRows is one table's live rows of a replayed delta, kept as the records
// the log holds: per rowid, where its record is. A row is decoded when it is
// read. Decoded, a row took 48 bytes a value and its own allocation, 4.5 times
// its bytes in the log, and the collector walked all of it at every cycle.
//
// A record is its length (4 bytes) and its bytes, as in a put.
type deltaRows struct {
	at map[int64]uint64
	// log is the replayed log, mapped: a reference is an offset into it.
	log []byte
	// own holds the records that are in no mapping -- a commit's of this
	// session, a catch-up's, a patched row's -- append-only, so a row decoded
	// from it stays good. A reference into it has deltaOwn set, then the
	// chunk's index and the offset in it.
	own [][]byte
	// sorted is every row in rowid order, kept until the next put or kill
	// (rowsFor): a transaction's statements each walk the same log.
	sorted []segOverlayRow
	// writes counts the puts and kills, and changed is their rowids, in order,
	// since the first index over these rows was built (deltaEqEntry,
	// deltaPKRun). rewrote is where in changed the last one of a row that was
	// here already ends.
	writes  int
	indexed bool
	changed []int64
	rewrote int
}

const (
	deltaOwn      = 1 << 63
	deltaOwnChunk = 1 << 16
)

func newDeltaRows(log []byte) *deltaRows {
	return &deltaRows{at: map[int64]uint64{}, log: log}
}

func (d *deltaRows) len() int {
	if d == nil {
		return 0
	}
	return len(d.at)
}

func (d *deltaRows) has(rid int64) bool {
	if d == nil {
		return false
	}
	_, ok := d.at[rid]
	return ok
}

// keys is every live rowid, in no order.
func (d *deltaRows) keys() iter.Seq[int64] {
	if d == nil {
		return maps.Keys(map[int64]uint64(nil))
	}
	return maps.Keys(d.at)
}

// record is the record ref names.
func (d *deltaRows) record(ref uint64) []byte {
	b := d.log
	if ref&deltaOwn != 0 {
		b, ref = d.own[ref&^deltaOwn>>32], uint64(uint32(ref))
	}
	n := uint64(binary.LittleEndian.Uint32(b[ref:]))
	return b[ref+4 : ref+4+n : ref+4+n]
}

// decode is ref's row in buf's storage when it fits, the columns outside cols
// valueUnread. The record was checked when it was put (checkRecord).
func (d *deltaRows) decode(ref uint64, buf []Value, cols columnMask) []Value {
	vals, err := decodeRecordMaskedInto(d.record(ref), buf, cols)
	if err != nil {
		panic(fmt.Sprintf("engine: segment delta: a checked record no longer decodes: %v", err))
	}
	if cols != allColumns {
		for i := range vals {
			if !cols.has(i) {
				vals[i] = Value{Typ: valueUnread}
			}
		}
	}
	return vals
}

// get is rid's row, newly allocated: the caller may keep it.
func (d *deltaRows) get(rid int64) ([]Value, bool) { return d.getCols(rid, allColumns) }

func (d *deltaRows) getCols(rid int64, cols columnMask) ([]Value, bool) {
	if d == nil {
		return nil, false
	}
	ref, ok := d.at[rid]
	if !ok {
		return nil, false
	}
	return d.decode(ref, nil, cols), true
}

// row is get without the report, for a rid known to be there.
func (d *deltaRows) row(rid int64) []Value {
	v, _ := d.get(rid)
	return v
}

// each calls fn with every row, in no order, in one buffer it reuses: fn may
// keep a value but not the slice.
func (d *deltaRows) each(cols columnMask, fn func(rid int64, vals []Value) bool) bool {
	if d == nil {
		return true
	}
	var buf []Value
	for rid, ref := range d.at {
		buf = d.decode(ref, buf, cols)
		if !fn(rid, buf) {
			return false
		}
	}
	return true
}

// rowids is every live rowid, ascending.
func (d *deltaRows) rowids() []int64 {
	if d == nil {
		return nil
	}
	out := make([]int64, 0, len(d.at))
	for rid := range d.at {
		out = append(out, rid)
	}
	slices.Sort(out)
	return out
}

// eachSorted is each in rowid order.
func (d *deltaRows) eachSorted(cols columnMask, fn func(rid int64, vals []Value) bool) bool {
	var buf []Value
	for _, rid := range d.rowids() {
		buf = d.decode(d.at[rid], buf, cols)
		if !fn(rid, buf) {
			return false
		}
	}
	return true
}

// ownRecord makes room for a record of n bytes outside the log and returns it,
// its length written, and its reference.
func (d *deltaRows) ownRecord(n int) ([]byte, uint64) {
	k := len(d.own) - 1
	if k < 0 || cap(d.own[k])-len(d.own[k]) < n+4 {
		d.own = append(d.own, make([]byte, 0, max(n+4, deltaOwnChunk)))
		k++
	}
	c := d.own[k]
	at := len(c)
	c = binary.LittleEndian.AppendUint32(c, uint32(n))
	d.own[k] = c[:at+4+n]
	return d.own[k][at+4 : at+4 : at+4+n], deltaOwn | uint64(k)<<32 | uint64(at)
}

func (d *deltaRows) putVals(rid int64, vals []Value) {
	b, ref := d.ownRecord(recordSize(vals))
	appendRecord(b, vals)
	d.set(rid, ref)
}

func (d *deltaRows) putRecord(rid int64, rec []byte) {
	b, ref := d.ownRecord(len(rec))
	_ = append(b, rec...)
	d.set(rid, ref)
}

// checkRecord reports whether rec decodes, allocating nothing: buf is reused.
func checkRecord(rec []byte, buf *[]Value) error {
	vals, err := decodeRecordMaskedInto(rec, *buf, 0)
	if err == nil {
		*buf = vals
	}
	return err
}

func (d *deltaRows) set(rid int64, ref uint64) {
	d.noteChange(rid)
	d.at[rid] = ref
}

func (d *deltaRows) kill(rid int64) {
	d.noteChange(rid)
	delete(d.at, rid)
}

func (d *deltaRows) noteChange(rid int64) {
	d.sorted = nil
	d.writes++
	if d.indexed {
		d.changed = append(d.changed, rid)
		if d.has(rid) {
			d.rewrote = len(d.changed)
		}
	}
}
