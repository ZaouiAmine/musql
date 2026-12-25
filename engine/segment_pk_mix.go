package engine

import (
	"cmp"
	"slices"
	"sort"
	"sync/atomic"
)

// segPKMixesServed counts the seeks segPKMixSeek positioned, for tests.
var segPKMixesServed atomic.Int64

// segPKMix is the rows of a WITHOUT ROWID table an equality on a prefix of its
// PRIMARY KEY selects, in the order of the rest of that key or its reverse: the
// segments' rows, a run of o, merged with the rows written since -- the log's
// and the session's own. They are listed as they are asked for (segKeyMerge),
// so "WHERE a = ? ORDER BY b DESC LIMIT 1" reads the rows it returns rather than
// building and sorting every row under a.
type segPKMix struct {
	cur    *vdbeCursor
	key    *autoIndexKey
	plans  []segColPlan
	enc    TextEncoding
	pinned int // the key's leading columns the seek pins
	rev    bool

	o *segPKOrder
	// lo up to hi is the run's places left, and gone the places in it of the
	// rows a later write replaced or removed, ascending.
	lo, hi int
	gone   []int32

	// over is the later rows, a heap in walk order; live reads those with no
	// values of their own.
	over []segMixRow
	live *deltaRows
}

type segMixRow struct {
	rowid uint64
	ref   uint64
	vals  []Value // the session's own row, nil for one of the log's
	key   []Value // its values in the key's columns
}

// segPKMixSeek positions cur, whose index seek the statement wants in the order
// idxSeekOrder, on a segPKMix. false, having done nothing, where the seek and
// the order are not the two halves of the PRIMARY KEY, or the rows are not the
// segments' and a write's beside them.
func (p *ReadOnlyPager) segPKMixSeek(cur *vdbeCursor) bool {
	key, order := cur.tbl.pkOrderKey(), cur.idxSeekOrder
	if key == nil || order == nil || order.exprs != nil || order.multiOr != nil || cur.hasGeneratedCols() ||
		p == nil || p.segs == nil {
		return false
	}
	keys := append([]idxSeekKey{cur.firstSeekKey()}, cur.idxSeekMore...)
	for _, k := range keys {
		if k.set != nil || k.rng != nil || k.probe.Typ == Null {
			return false
		}
	}
	rev, ok := pkRestOrder(key, order, len(keys))
	if !ok {
		return false
	}
	// The rows' three layers: the segments, the log over them, and what the
	// session wrote since.
	src, root := p.segs, cur.tbl.root
	var own *rowStore
	if src.isLive(root) {
		rows, have, err := src.liveRows(root)
		if err != nil || !have || rows == nil || rows.seg == nil || rows.baseGone || rows.spill != nil ||
			rows.seg.rp == nil || rows.seg.rp.segs == nil || rows.seg.rp.segs.isLive(rows.seg.root) {
			return false
		}
		own, src, root = rows, rows.seg.rp.segs, rows.seg.root
	}
	segs, ok := segsWithRows(src.byRoot[root], len(cur.tbl.cols))
	if !ok {
		return false
	}
	weigh := func(n int) (int, bool) {
		if listed, ok := cur.seekEstimate(); ok {
			return listed, true
		}
		return n, true
	}
	o, lo, hi, ok := p.segPKSeekSpanOf(cur, segs, true, weigh)
	if !ok {
		return false
	}
	m := &segPKMix{cur: cur, key: key, plans: segColPlansFor(cur.tbl), enc: p.encoding(), pinned: len(keys), rev: rev, o: o, lo: lo, hi: hi}
	probes := make([]Value, m.pinned)
	for i, c := range key.cols[:m.pinned] {
		probes[i] = keys[slices.IndexFunc(keys, func(k idxSeekKey) bool { return k.col == c })].probe
	}
	m.addWrites(src, root, own, probes)
	left := m.hi - m.lo - len(m.gone) + len(m.over)
	into := &cur.pointSrc
	base := segRowSource{list: true, listSegs: into.listSegs[:0], listRows: into.listRows[:0], listKeys: into.listKeys, listPerm: into.listPerm,
		listHits: into.listHits, cols: m.plans}
	if left > 0 {
		base.listMore = &segKeyMerge{mix: m, left: left, chunk: segPKMixFirst}
	}
	*into = base
	segPKMixesServed.Add(1)
	cur.seekGen = seekGens.Add(1)
	cur.rowids, cur.rows = cur.rowids[:0], cur.rows[:0]
	cur.segSrc, cur.segCur, cur.segSrcCols = into, nil, into.cols
	cur.streamErrPending = nil
	cur.pos, cur.rowidNull = -1, false
	return true
}

// segPKMixFirst is the rows a mix lists first: a LIMIT 1 asks for one.
const segPKMixFirst = 4

// pkRestOrder reports whether order, for rows that agree on key's first pinned
// columns, is the order of the rest of key, or its reverse (rev). The rest is
// asked for whole: with no two rows equal on it, no tie is left to break.
func pkRestOrder(key, order *autoIndexKey, pinned int) (rev, ok bool) {
	if pinned > len(key.cols) || len(order.colls) != len(order.cols) || len(order.desc) != len(order.cols) {
		return false, false
	}
	same, flipped := true, true
	k := pinned
	for i, c := range order.cols {
		if k == len(key.cols) {
			break // every row is told apart already
		}
		if at := slices.Index(key.cols[:pinned], c); at >= 0 {
			if !equalFoldName(effectiveCollation(order.colls[i]), effectiveCollation(key.colls[at])) {
				return false, false
			}
			continue
		}
		if c != key.cols[k] || !equalFoldName(effectiveCollation(order.colls[i]), effectiveCollation(key.colls[k])) {
			return false, false
		}
		same, flipped = same && order.desc[i] == key.desc[k], flipped && order.desc[i] != key.desc[k]
		k++
	}
	return !same, k == len(key.cols) && (same || flipped)
}

// addWrites takes in the rows written since the segments: which of the run's
// they replaced or removed, and which of them the seek selects.
func (m *segPKMix) addWrites(src *segSource, root uint32, own *rowStore, probes []Value) {
	var ranks [][]int32
	drop := func(rowid uint64) {
		for si, s := range m.o.segs {
			if int64(rowid) < int64(s.Rowid(0)) || int64(rowid) > int64(s.Rowid(s.nRows-1)) {
				continue
			}
			r := sort.Search(s.nRows, func(i int) bool { return int64(s.Rowid(i)) >= int64(rowid) })
			if r == s.nRows || s.Rowid(r) != rowid {
				continue
			}
			if ranks == nil {
				ranks = m.o.ranks()
			}
			if at := int(ranks[si][r]); at >= m.lo && at < m.hi {
				m.gone = append(m.gone, int32(at))
			}
			return
		}
	}
	var arena []Value
	nk := len(m.key.cols)
	add := func(row segMixRow, vals []Value) {
		for i, probe := range probes {
			if compareValuesCollatedEnc(vals[m.key.cols[i]], probe, m.key.colls[i], m.enc) != 0 {
				return
			}
		}
		if cap(arena)-len(arena) < nk {
			arena = make([]Value, 0, 64*nk)
		}
		for _, c := range m.key.cols {
			arena = append(arena, vals[c])
		}
		row.key = arena[len(arena)-nk : len(arena) : len(arena)]
		m.over = append(m.over, row)
	}
	if ti, known := src.tableOf[root]; known && src.delta != nil && !src.delta.emptyFor(ti) {
		m.live = src.delta.live[ti]
		var cols columnMask
		for _, c := range m.key.cols {
			cols = cols.with(c)
		}
		var buf []Value
		if m.live != nil {
			for rid, ref := range m.live.at {
				drop(uint64(rid))
				if own != nil {
					if _, over := own.m[uint64(rid)]; over || own.isGone(uint64(rid)) {
						continue
					}
				}
				buf = m.live.decode(ref, buf, cols)
				add(segMixRow{rowid: uint64(rid), ref: ref}, buf)
			}
		}
		for rid := range src.delta.dead[ti] {
			drop(uint64(rid))
		}
	}
	if own != nil {
		for rid := range own.gone {
			drop(rid)
		}
		for rid, vals := range own.m {
			drop(rid)
			add(segMixRow{rowid: rid, vals: vals}, vals)
		}
	}
	slices.Sort(m.gone)
	m.gone = slices.Compact(m.gone)
	for i := len(m.over)/2 - 1; i >= 0; i-- {
		m.down(i)
	}
}

// compare orders two rows' values in the key's columns as the walk meets them.
func (m *segPKMix) compare(a func(k int) Value, b []Value) int {
	for k := m.pinned; k < len(m.key.cols); k++ {
		c := compareValuesCollatedEnc(a(k), b[k], m.key.colls[k], m.enc)
		if c != 0 {
			if m.key.desc[k] != m.rev {
				return -c
			}
			return c
		}
	}
	return 0
}

func (m *segPKMix) down(i int) {
	for {
		c := 2*i + 1
		if c >= len(m.over) {
			return
		}
		before := func(a, b int) bool {
			ka := m.over[a].key
			return m.compare(func(k int) Value { return ka[k] }, m.over[b].key) < 0
		}
		if c+1 < len(m.over) && before(c+1, c) {
			c++
		}
		if !before(c, i) {
			return
		}
		m.over[c], m.over[i] = m.over[i], m.over[c]
		i = c
	}
}

// next is the walk's next row: a place in o, or, with at -1, one of over's.
// The caller asks for no more than there are.
func (m *segPKMix) next() (at int, row segMixRow) {
	at = -1
	for m.lo < m.hi {
		if m.rev {
			if n := len(m.gone); n > 0 && int(m.gone[n-1]) == m.hi-1 {
				m.gone, m.hi = m.gone[:n-1], m.hi-1
				continue
			}
			at = m.hi - 1
		} else {
			if len(m.gone) > 0 && int(m.gone[0]) == m.lo {
				m.gone, m.lo = m.gone[1:], m.lo+1
				continue
			}
			at = m.lo
		}
		break
	}
	if len(m.over) > 0 && (at < 0 || m.compare(func(k int) Value { return m.o.keyAt(at, k, m.key, m.plans) }, m.over[0].key) > 0) {
		row = m.over[0]
		n := len(m.over) - 1
		m.over[0] = m.over[n]
		m.over = m.over[:n]
		m.down(0)
		return -1, row
	}
	if m.rev {
		m.hi--
	} else {
		m.lo++
	}
	return at, row
}

// fill lists the next n rows in src. The later rows among them are put in a
// segment of their own, which is what a list names its rows by. false, with the
// cursor's streamErrPending set, where they do not fit one.
func (m *segPKMix) fill(src *segRowSource, n int) bool {
	type pick struct {
		segMixRow
		at int
	}
	var picks []pick
	for range n {
		at, row := m.next()
		if at >= 0 {
			e := m.o.ord[at]
			src.listSegs, src.listRows = append(src.listSegs, m.o.segs[e>>32]), append(src.listRows, int(uint32(e)))
			continue
		}
		picks = append(picks, pick{row, len(src.listRows)})
		src.listSegs, src.listRows = append(src.listSegs, nil), append(src.listRows, 0)
	}
	if len(picks) == 0 {
		return true
	}
	slices.SortFunc(picks, func(a, b pick) int { return cmp.Compare(int64(a.rowid), int64(b.rowid)) })
	cols := m.cur.tbl.cols
	rowids, rows := make([]uint64, len(picks)), make([][]Value, len(picks))
	for i, k := range picks {
		vals := k.vals
		if vals == nil {
			vals = m.live.decode(k.ref, nil, allColumns)
		}
		rowids[i], rows[i] = k.rowid, padStoredRow(cols, vals)
	}
	raw, err := buildSegmentWith(nil, cols, rowids, rows, false)
	var sg *segment
	if err == nil {
		sg, err = openSegment(alignedSegment(raw))
	}
	if err != nil {
		m.cur.streamErrPending = err
		return false
	}
	for i, k := range picks {
		src.listSegs[k.at], src.listRows[k.at] = sg, i
	}
	return true
}
