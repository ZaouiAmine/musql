package engine

import (
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"runtime"
	"testing"
)

// TestCheckedRecordAlwaysDecodes: a record checkRecord passes decodes under
// every mask, which deltaRows.decode relies on, over valid records with bytes
// changed and cut.
func TestCheckedRecordAlwaysDecodes(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	var buf []Value
	passed := 0
	for range 300000 {
		vals := make([]Value, rng.IntN(12))
		for i := range vals {
			switch rng.IntN(5) {
			case 0:
				vals[i] = Value{Typ: Int, I: rng.Int64() >> rng.IntN(64)}
			case 1:
				vals[i] = Value{Typ: Float, F: rng.Float64()}
			case 2:
				vals[i] = Value{Typ: Text, S: make([]byte, rng.IntN(90))}
			case 3:
				vals[i] = Value{Typ: Blob, S: make([]byte, rng.IntN(20))}
			}
		}
		rec := appendRecord(nil, vals)
		for range rng.IntN(4) {
			rec[rng.IntN(len(rec))] = byte(rng.Uint32())
		}
		if rng.IntN(3) == 0 {
			rec = rec[:rng.IntN(len(rec)+1)]
		}
		if checkRecord(rec, &buf) != nil {
			continue
		}
		passed++
		for _, mask := range []columnMask{allColumns, 0, columnMask(rng.Uint64())} {
			if _, err := decodeRecordMaskedInto(rec, nil, mask); err != nil {
				t.Fatalf("record %x passed the check and fails under mask %x: %v", rec, mask, err)
			}
		}
	}
	if passed < 1000 {
		t.Fatalf("only %d records passed the check", passed)
	}
}

// TestSessionHoldsTheLogOnceAndEncoded: a session's memory for its log stays
// under the log's own size, whether it replayed the log or wrote it. Decoded
// and held twice, it was nine times that.
func TestSessionHoldsTheLogOnceAndEncoded(t *testing.T) {
	compactionOffForTest = true
	defer func() { compactionOffForTest = false }()
	path := filepath.Join(t.TempDir(), "h.musq")
	buildDB(t, path, `CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT, s TEXT)`, `INSERT INTO t VALUES(0, 0, 0, 'x')`)
	s, err := OpenWrite(path)
	if err != nil {
		t.Fatal(err)
	}
	heap := func() int64 {
		runtime.GC()
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return int64(m.HeapAlloc)
	}
	before := heap()
	for i := range 60 {
		mustCommit(t, s, fmt.Sprintf(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<1000)
			INSERT INTO t SELECT %d*1000+i, i, i*7, 'a row of the log '||i FROM n`, i))
	}
	log := s.deltaEnd
	if log < 1<<20 {
		t.Fatalf("the log is %d bytes: the rows did not go to it", log)
	}
	if got := heap() - before; got > 3*log {
		t.Errorf("writing a log of %d bytes left %d bytes held", log, got)
	}
	want := render(t, s, `SELECT count(*), sum(a), sum(b), max(s) FROM t`)
	for _, tb := range s.tables {
		if tb.rows != nil && len(tb.rows.m) != 0 {
			t.Errorf("%s holds %d committed rows decoded", tb.name, len(tb.rows.m))
		}
	}
	s.Discard()
	s = nil
	before = heap()
	r, err := OpenWrite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Discard()
	if got := render(t, r, `SELECT count(*), sum(a), sum(b), max(s) FROM t`); got != want {
		t.Fatalf("reopened: %s, want %s", got, want)
	}
	if got := heap() - before; got > 2*log {
		t.Errorf("replaying a log of %d bytes left %d bytes held", log, got)
	}
	t.Logf("log %d bytes", log)
}

// TestAbsorbCommitAppliesAllOrNothing: a batch the view cannot take whole
// leaves it as it was.
func TestAbsorbCommitAppliesAllOrNothing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.musq")
	buildDB(t, path, `CREATE TABLE t(id INTEGER PRIMARY KEY, a INT)`, `INSERT INTO t VALUES(1, 1)`)
	execDB(t, path, `INSERT INTO t VALUES(2, 2)`)
	s, err := OpenWrite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Discard()
	st := deltaStateOf(s.src)
	if st == nil {
		t.Fatal("no log to move")
	}
	live, batches := st.live[0].len(), st.batches
	put := SegDeltaRecord{Table: 0, Rowid: 9, Vals: []Value{{Typ: Null}, {Typ: Int, I: 9}}}
	for _, bad := range []SegDeltaRecord{{Table: 0, Seg: []byte("not a segment")}, {Catalog: []byte{1}}} {
		if s.absorbCommit([]SegDeltaRecord{put, bad}, nil) {
			t.Fatal("a bad record was taken in")
		}
		if st.live[0].len() != live || st.batches != batches || len(st.segs[0]) != 0 {
			t.Fatal("a refused batch moved the view")
		}
	}
}
