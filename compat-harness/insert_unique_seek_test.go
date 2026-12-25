package compat

import (
	"fmt"
	"math/rand/v2"
	"testing"
)

// TestInsertUniqueSeekMatchesOracle: single-row writes against UNIQUE keys of
// tables with thousands of committed rows, each in a transaction of its own or a
// few to one, conflict as C SQLite's do: which are refused, which rows a REPLACE
// removes, what an upsert changes, and which foreign keys find a parent.
func TestInsertUniqueSeekMatchesOracle(t *testing.T) {
	const rows = 3000
	fill := func(cols string) string {
		return fmt.Sprintf(` WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < %d) SELECT %s FROM c`, rows, cols)
	}
	base := []string{
		`PRAGMA foreign_keys = ON`,
		`CREATE TABLE a(id INTEGER PRIMARY KEY, x INT UNIQUE, y TEXT COLLATE NOCASE UNIQUE, z, n INT, UNIQUE(z, n))`,
		`CREATE TABLE w(p INT, q TEXT, r INT, PRIMARY KEY(p DESC, q)) WITHOUT ROWID`,
		`CREATE TABLE g(k INT, half INT AS (k / 2) UNIQUE, v)`,
		`CREATE TABLE f(i INTEGER PRIMARY KEY, x INT REFERENCES a(x) ON DELETE CASCADE, y TEXT REFERENCES a(y))`,
		`INSERT INTO a` + fill(`i, i * 3, 'Key' || i, i % 50, i`),
		`INSERT INTO w` + fill(`i % 60, 'q' || i, i`),
		`INSERT INTO g` + fill(`i * 2, i`),
		`INSERT INTO f` + fill(`i, i * 3, NULL`),
		`VACUUM`,
	}
	dump := []string{`SELECT * FROM a ORDER BY id`, `SELECT * FROM w ORDER BY p, q`, `SELECT * FROM g ORDER BY k, v`, `SELECT * FROM f ORDER BY i`}
	for seed := range uint64(4) {
		r := rand.New(rand.NewPCG(seed, 9))
		stmts := append([]string(nil), base...)
		or := func() string { return []string{"", " OR IGNORE", " OR REPLACE", " OR FAIL"}[r.IntN(4)] }
		one := func() string {
			i := r.IntN(rows * 4 / 3)
			return []string{
				fmt.Sprintf(`INSERT%s INTO a VALUES(NULL, %d, 'kEY%d', %d, %d) RETURNING id`, or(), r.IntN(rows*4), i, r.IntN(60), r.IntN(rows*2)),
				fmt.Sprintf(`INSERT INTO a(x, y, z, n) VALUES(%d, 'new%d', 7.0, %d) ON CONFLICT(x) DO UPDATE SET y = y || '+', z = excluded.z RETURNING id, y`, i*3, i, r.IntN(rows)),
				fmt.Sprintf(`INSERT%s INTO w VALUES(%d, 'q%d', -1)`, or(), i%60, i),
				fmt.Sprintf(`INSERT INTO w VALUES('%d', 'q%d', -2) ON CONFLICT DO UPDATE SET r = r + 1, q = q || 'u'`, i%60, i),
				fmt.Sprintf(`INSERT%s INTO g(k, v) VALUES(%d, 'n')`, or(), i*2+1),
				fmt.Sprintf(`INSERT INTO f(x, y) VALUES(%d, 'KEY%d')`, i, i),
				fmt.Sprintf(`UPDATE%s a SET x = x + %d, y = 'key%d' WHERE id = %d`, or(), r.IntN(4), i, 1+r.IntN(rows)),
				fmt.Sprintf(`UPDATE%s w SET p = p + 1 WHERE p = %d AND q = 'q%d'`, or(), i%60, i),
				fmt.Sprintf(`DELETE FROM a WHERE x = %d`, i*3),
			}[r.IntN(9)]
		}
		for range 60 {
			if r.IntN(2) == 0 {
				stmts = append(stmts, one())
				continue
			}
			stmts = append(stmts, `BEGIN`, one(), one(), one(), []string{`COMMIT`, `COMMIT`, `ROLLBACK`}[r.IntN(3)])
		}
		cfaDiffer(t, fmt.Sprintf("insertuniqueseek/%d", seed), append(stmts, dump...))
	}
}
