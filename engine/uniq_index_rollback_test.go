package engine

import (
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"testing"
)

// conflictIndexes checks the conflict index n's stores hold of each index against
// one built from the rows now, and counts them.
func conflictIndexes(t *testing.T, n *Session, after string) int {
	t.Helper()
	held := 0
	for _, tb := range n.tables {
		if tb.rows == nil {
			continue
		}
		for of, ix := range tb.rows.uqIdx {
			at := slices.IndexFunc(n.indexes, func(i *indexMeta) bool { return i.origin() == of })
			if at < 0 {
				continue // dropped
			}
			held++
			idx := n.indexes[at]
			colls, _ := uniqCollations(idx)
			if ix.ipk != tb.ipkIndex || !slices.Equal(ix.cols, idx.colIdx) || !slices.Equal(ix.colls, colls) {
				continue // rebuilt when it is next asked
			}
			want := (&rowStore{m: map[uint64][]Value{}}).buildUniqIndex(tb, idx, colls)
			for rid, vals := range tb.rows.all() {
				want.add(rid, vals)
			}
			if !sameRowidLists(ix.keys, want.keys) || !slices.Equal(sortedCopy(ix.loose), sortedCopy(want.loose)) {
				t.Fatalf("after %s: the conflict index of %s is not that of the rows of %s", after, idx.name, tb.name)
			}
		}
	}
	return held
}

// TestRollbackKeepsConflictIndex: ROLLBACK and ROLLBACK TO put copies in the
// place of the indexes, and the next write finds the conflict index already
// built instead of building another beside it.
func TestRollbackKeepsConflictIndex(t *testing.T) {
	path := filepath.Join(t.TempDir(), "r.musq")
	buildDB(t, path, `CREATE TABLE t(k INT UNIQUE, v)`,
		`INSERT INTO t WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 500) SELECT i, 0 FROM c`)
	n, err := OpenWrite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Discard()
	exec := func(q string) {
		t.Helper()
		if err := n.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	// The first INSERT may seek its key instead (segUniqCandidates), the second is past what seeks may cost here.
	exec(`INSERT INTO t VALUES(1000, 1)`)
	exec(`INSERT INTO t VALUES(1001, 1)`)
	var built *rsUniqIndex
	for _, ix := range n.tableNamed("t").rows.uqIdx {
		built = ix
	}
	for i := range 5 {
		for _, q := range []string{`BEGIN`, `INSERT INTO t VALUES(%d, 1)`, `SAVEPOINT s`, `INSERT INTO t VALUES(1%d, 1)`, `ROLLBACK TO s`,
			`INSERT INTO t VALUES(1%d, 2)`, `ROLLBACK`, `INSERT INTO t VALUES(%d, 3)`} {
			if q[0] == 'I' {
				q = fmt.Sprintf(q, 2000+i)
			}
			exec(q)
			conflictIndexes(t, n, q)
			if held := len(n.tableNamed("t").rows.uqIdx); held != 1 {
				t.Fatalf("round %d, %s: %d conflict indexes held, want 1", i, q, held)
			}
		}
	}
	for _, ix := range n.tableNamed("t").rows.uqIdx {
		if built == nil || ix != built {
			t.Fatal("the conflict index was built again")
		}
	}
	if err := n.Exec(`INSERT INTO t VALUES(2004, 4)`); err == nil {
		t.Fatal("a taken key was accepted")
	}
	exec(`INSERT INTO t VALUES(12004, 4)`)
}

// TestConflictIndexIsExactThroughRollbacks: random writes, savepoints and schema
// changes, kept and rolled back, leave each conflict index that of its rows.
func TestConflictIndexIsExactThroughRollbacks(t *testing.T) {
	for seed := range uint64(12) {
		path := filepath.Join(t.TempDir(), "x.musq")
		buildDB(t, path, `CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b TEXT COLLATE NOCASE UNIQUE, c INT, d, UNIQUE(c, a))`,
			`CREATE TABLE w(p INT, q TEXT, PRIMARY KEY(p, q)) WITHOUT ROWID`, `CREATE UNIQUE INDEX td ON t(d)`,
			`INSERT INTO t WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 200) SELECT i, i % 7, 'k' || i, i, i * 2 FROM c`,
			`INSERT INTO w SELECT a, b FROM t`)
		n, err := OpenWrite(path)
		if err != nil {
			t.Fatal(err)
		}
		r := rand.New(rand.NewPCG(seed, 1))
		held := 0
		for range 400 {
			i := r.IntN(400)
			q := []string{
				fmt.Sprintf(`INSERT OR REPLACE INTO t(a, b, c, d) VALUES(%d, 'K%d', %d, %d)`, i%7, i, r.IntN(400), r.IntN(800)),
				fmt.Sprintf(`INSERT OR IGNORE INTO t(a, b, c, d) VALUES(%d, 'x%d', %d, NULL)`, i%7, i, r.IntN(400)),
				fmt.Sprintf(`UPDATE OR IGNORE t SET b = 'k%d', c = c + 1 WHERE id = %d`, r.IntN(400), i),
				fmt.Sprintf(`DELETE FROM t WHERE id = %d`, i),
				fmt.Sprintf(`INSERT OR REPLACE INTO w VALUES(%d, 'k%d')`, i%7, i),
				fmt.Sprintf(`UPDATE OR REPLACE w SET p = p + 1 WHERE q = 'k%d'`, i),
				`BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT s`, `ROLLBACK TO s`, `RELEASE s`, `BEGIN`, `ROLLBACK`,
				`DELETE FROM w`, `ALTER TABLE t ADD COLUMN e DEFAULT 5`, `ALTER TABLE t DROP COLUMN e`, `DROP INDEX td`,
				`CREATE UNIQUE INDEX td ON t(d)`, `CREATE UNIQUE INDEX td ON t(id, d)`,
			}[r.IntN(20)]
			_ = n.Exec(q) // a statement with nothing to act on, or one the rows refuse, fails
			held += conflictIndexes(t, n, q)
		}
		if held < 400 {
			t.Fatalf("seed %d: %d conflict indexes looked at: the test shows little", seed, held)
		}
		n.Discard()
	}
}
