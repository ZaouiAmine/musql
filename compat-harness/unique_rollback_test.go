package compat

import (
	"fmt"
	"math/rand/v2"
	"testing"
)

// TestUniqueAfterRollbackMatchesOracle: after transactions and savepoints are
// kept and rolled back, writes against UNIQUE keys are refused, replace and
// upsert as C SQLite's do, over the keys the rollback gave back and took away.
func TestUniqueAfterRollbackMatchesOracle(t *testing.T) {
	base := []string{
		`CREATE TABLE a(id INTEGER PRIMARY KEY, x INT UNIQUE, y TEXT COLLATE NOCASE UNIQUE, z, n INT, UNIQUE(z, n))`,
		`CREATE TABLE w(p INT, q TEXT, r INT, PRIMARY KEY(p DESC, q)) WITHOUT ROWID`,
		`INSERT INTO a WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 40) SELECT i, i, 'Key' || i, i % 9, i FROM c`,
		`INSERT INTO w SELECT n % 20, y, n FROM a`,
	}
	for seed := range uint64(6) {
		r := rand.New(rand.NewPCG(seed, 17))
		or := func() string { return []string{"", " OR IGNORE", " OR REPLACE", " OR ROLLBACK"}[r.IntN(4)] }
		stmts := append([]string(nil), base...)
		for range 700 {
			i := r.IntN(60)
			stmts = append(stmts, []string{
				fmt.Sprintf(`INSERT%s INTO a VALUES(NULL, %d, 'kEY%d', %d, %d)`, or(), r.IntN(60), i, r.IntN(9), r.IntN(60)),
				fmt.Sprintf(`INSERT INTO a(x, y, z, n) VALUES(%d, 'n%d', 1.0, %d) ON CONFLICT(x) DO UPDATE SET n = n + 60 RETURNING id, n`, i, i, r.IntN(60)),
				fmt.Sprintf(`UPDATE%s a SET x = x + 1, y = 'KEY%d' WHERE id = %d`, or(), r.IntN(60), i),
				fmt.Sprintf(`DELETE FROM a WHERE x = %d`, i),
				fmt.Sprintf(`INSERT%s INTO w VALUES(%d, 'Key%d', -1)`, or(), i%20, i),
				fmt.Sprintf(`UPDATE%s w SET p = p + 1 WHERE q = 'Key%d'`, or(), i),
				`BEGIN`, `BEGIN`, `COMMIT`, `ROLLBACK`, `ROLLBACK`, `SAVEPOINT s`, `ROLLBACK TO s`, `ROLLBACK TO s`, `RELEASE s`,
				`DELETE FROM w WHERE p < 10`,
			}[r.IntN(16)])
		}
		cfaDiffer(t, fmt.Sprintf("uniqueafterrollback/%d", seed), append(stmts, `SELECT * FROM a ORDER BY id`, `SELECT * FROM w ORDER BY p, q`))
	}
}
