package engine

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// uniqSeekSchema holds a UNIQUE key of every kind: a rowid table's, a WITHOUT
// ROWID table's, over the rowid's alias, under each collation, over a computed
// column, and over a column added after the rows were written.
var uniqSeekSchema = []string{
	`CREATE TABLE a(id INTEGER PRIMARY KEY, x, y TEXT COLLATE NOCASE, z TEXT COLLATE RTRIM, n INT, UNIQUE(x), UNIQUE(y, n), UNIQUE(z, x), UNIQUE(id, n))`,
	`CREATE TABLE w(p INT, q TEXT, r REAL, PRIMARY KEY(p, q)) WITHOUT ROWID`,
	`CREATE TABLE c(k INT, UNIQUE(k))`,
	`CREATE TABLE g(a INT, b INT AS (a % 300) UNIQUE, s INT AS (a % 400) STORED UNIQUE)`,
	`CREATE TABLE d(id INTEGER PRIMARY KEY, y TEXT COLLATE NOCASE UNIQUE, z TEXT COLLATE RTRIM UNIQUE, n INT, b TEXT, UNIQUE(id, n), UNIQUE(b, n))`,
}

// uniqSeekValue is one of a few values, so that keys collide across storage
// classes, letter case and trailing spaces.
func uniqSeekValue(r *rand.Rand) string {
	i := r.IntN(400)
	return []string{fmt.Sprint(i), fmt.Sprintf("%d.0", i), fmt.Sprintf("%d.5", i), fmt.Sprintf("'%d'", i), fmt.Sprintf("'k%d'", i),
		fmt.Sprintf("'K%d'", i), fmt.Sprintf("'k%d  '", i), fmt.Sprintf("x'6b%02x'", i%256), "NULL"}[r.IntN(9)]
}

// TestUniqueSeekFindsWhatAScanDoes: the rows a write conflicts with are the same
// asked of the segments' column indexes as read from the whole table, over
// committed segments, a log, and rows the transaction wrote and deleted.
func TestUniqueSeekFindsWhatAScanDoes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "u.musq")
	buildDB(t, path, uniqSeekSchema...)
	r := rand.New(rand.NewPCG(3, 5))
	write := func(n *Session, count int) {
		for range count {
			v := func() string { return uniqSeekValue(r) }
			q := []string{
				fmt.Sprintf(`INSERT OR IGNORE INTO a(x, y, z, n) VALUES(%s, %s, %s, %d)`, v(), v(), v(), r.IntN(9)),
				fmt.Sprintf(`INSERT OR IGNORE INTO w VALUES(%d, %s, %d)`, r.IntN(90), "coalesce("+v()+", '')", r.IntN(9)),
				fmt.Sprintf(`INSERT OR IGNORE INTO c(k) VALUES(%s)`, v()),
				fmt.Sprintf(`INSERT OR IGNORE INTO g(a) VALUES(%d)`, r.IntN(4000)),
				fmt.Sprintf(`INSERT OR IGNORE INTO d(y, z, n, b) VALUES('%s%d', 'k%d%s', %d, 'k%d')`, []string{"k", "K"}[r.IntN(2)], r.IntN(400), r.IntN(400), []string{"", "  "}[r.IntN(2)], r.IntN(9), r.IntN(400)),
				fmt.Sprintf(`DELETE FROM a WHERE n = %d AND x = %s`, r.IntN(9), v()),
				fmt.Sprintf(`DELETE FROM w WHERE p = %d`, r.IntN(400)),
			}[r.IntN(7)]
			if err := n.Exec(q); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
	}
	open := func() *Session {
		n, err := OpenWrite(path)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	n := open()
	write(n, 3000)
	if _, err := n.Commit(); err != nil {
		t.Fatal(err)
	}
	n.Discard()
	execDB(t, path, `VACUUM`, `ALTER TABLE c ADD COLUMN d INT DEFAULT 7`, `CREATE UNIQUE INDEX cd ON c(d, k)`)
	n = open()
	write(n, 300)
	if _, err := n.Commit(); err != nil {
		t.Fatal(err)
	}
	n.Discard()

	n = open()
	defer n.Discard()
	asked, answered, found := map[string]int{}, map[string]int{}, map[string]int{}
	for step := range 30 {
		write(n, 10)
		for _, idx := range n.indexes {
			if !idx.unique || idx.exprOrPartial {
				continue
			}
			tbl := n.tableNamed(idx.table)
			colls, ok := uniqCollations(idx)
			if !ok {
				t.Fatalf("%s: no collations", idx.name)
			}
			for range 25 {
				cand := make([]Value, len(idx.colIdx))
				for i := range cand {
					cand[i] = []Value{{Typ: Int, I: int64(r.IntN(400))}, {Typ: Int, I: int64(r.IntN(9))}, {Typ: Float, F: float64(r.IntN(800)) / 2},
						{Typ: Text, S: fmt.Appendf(nil, "%d", r.IntN(400))}, {Typ: Text, S: fmt.Appendf(nil, "k%d", r.IntN(400))},
						{Typ: Text, S: fmt.Appendf(nil, "K%d ", r.IntN(400))}, {Typ: Blob, S: []byte{'k', byte(r.IntN(256))}}}[r.IntN(7)]
				}
				if r.IntN(2) == 0 { // a key some row holds
					rids := slices.Collect(maps.Keys(maps.Collect(tbl.rows.all())))
					if r.IntN(2) == 0 { // one this transaction wrote
						rids = slices.Collect(maps.Keys(tbl.rows.m))
					}
					if len(rids) == 0 {
						continue
					}
					slices.Sort(rids)
					rid := rids[r.IntN(len(rids))]
					vals, _ := tbl.rows.get(rid)
					for i, c := range idx.colIdx {
						cand[i] = indexColumnValue(tbl, rid, padStoredRow(tbl.cols, vals), c)
					}
				}
				if slices.ContainsFunc(cand, func(v Value) bool { return v.Typ == Null }) {
					continue
				}
				name := idx.table + "(" + strings.Join(idx.cols, ",") + ")"
				asked[name]++
				tbl.rows.uqWork = 0
				rowids, ok := tbl.rows.segUniqCandidates(tbl, idx, colls, cand)
				if !ok {
					continue
				}
				answered[name]++
				var got, want []uint64
				for _, rid := range rowids {
					if vals, have := tbl.rows.get(rid); have && uniqueKeyMatches(n.DB, tbl, idx, cand, rid, vals) {
						got = append(got, rid)
					}
				}
				for _, h := range scanUniqueConflicts(n.DB, tbl, idx, cand, nil) {
					want = append(want, h.rowid)
				}
				slices.Sort(got)
				slices.Sort(want)
				found[name] += len(want)
				if !slices.Equal(got, want) {
					t.Fatalf("step %d, %s of %s, key %v: seek finds %v, a scan %v", step, idx.name, idx.table, cand, got, want)
				}
			}
		}
	}
	for name := range asked {
		t.Logf("%s: %d of %d keys sought, %d rows found", name, answered[name], asked[name], found[name])
	}
}

// TestInsertBuildsConflictIndexOnlyForManyRows: a few inserts seek the segments;
// a bulk one builds the conflict index.
func TestInsertBuildsConflictIndexOnlyForManyRows(t *testing.T) {
	path := filepath.Join(t.TempDir(), "i.musq")
	buildDB(t, path, `CREATE TABLE t(k INT UNIQUE, v)`,
		`INSERT INTO t WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 20000) SELECT i, 0 FROM c`)
	n, err := OpenWrite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Discard()
	built := func() int { return len(n.tableNamed("t").rows.uqIdx) }
	for i := range 20 {
		if err := n.Exec(fmt.Sprintf(`INSERT INTO t VALUES(%d, 1)`, 30000+i)); err != nil {
			t.Fatal(err)
		}
	}
	if built() != 0 {
		t.Fatal("20 inserts into 20,000 rows built the conflict index")
	}
	for _, k := range []int{7, 30005} {
		if err := n.Exec(fmt.Sprintf(`INSERT INTO t VALUES(%d, 1)`, k)); err == nil || err.Error() != "engine: INSERT into t: UNIQUE constraint failed: t.k" {
			t.Fatalf("a taken key %d: %v", k, err)
		}
	}
	if err := n.Exec(`INSERT INTO t WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 2000) SELECT 40000 + i, 0 FROM c`); err != nil {
		t.Fatal(err)
	}
	if built() != 1 {
		t.Fatal("2,000 inserts did not build it")
	}
}
