package compat

import "testing"

// TestDropColumnMovesTheIndexKeysMatchesOracle: after DROP COLUMN the columns
// that followed move down one, and a partial or expression index goes on being
// over the ones it names, with a DROP COLUMN rolled back too, and beside a TEMP
// table of the same name.
func TestDropColumnMovesTheIndexKeysMatchesOracle(t *testing.T) {
	writes := func(table string) []string {
		return []string{
			`INSERT INTO ` + table + `(x, n, y) VALUES(7, 1, 1)`, `INSERT INTO ` + table + `(x, n, y) VALUES(7, 1, 2)`, `INSERT INTO ` + table + `(x, n, y) VALUES(7, 2, 1)`,
			`INSERT INTO ` + table + `(x, n, y) VALUES(8, 1, 1)`, `INSERT INTO ` + table + `(x, n, y) VALUES(8, 3, 2)`, `UPDATE ` + table + ` SET n = 9 WHERE x = 7`,
			`INSERT OR REPLACE INTO ` + table + `(x, n, y) VALUES(7, 9, 5)`, `UPDATE ` + table + ` SET x = 7, n = 9 WHERE x = 8 AND y = 2`,
			`SELECT x, n, y FROM ` + table + ` ORDER BY rowid`, `SELECT x, n, y FROM ` + table + ` WHERE n = 9 AND x = 7 ORDER BY rowid`,
			`SELECT count(*) FROM ` + table + ` WHERE n + 1 = 10`,
		}
	}
	for _, index := range []string{`a(n) WHERE x = 7`, `a(n + 1)`, `a(n, x + 0)`, `a(y, n) WHERE n > 0`, `a(n)`, `a(x, y)`} {
		for _, unique := range []string{`UNIQUE `, ``} {
			create := `CREATE ` + unique + `INDEX i ON ` + index
			for name, before := range map[string][]string{
				"dropped":        {`CREATE TABLE a(o, x, n, y)`, create, `INSERT INTO a VALUES(0, 7, 50, 50)`, `ALTER TABLE a DROP COLUMN o`},
				"dropped two":    {`CREATE TABLE a(o, x, p, n, y)`, create, `ALTER TABLE a DROP COLUMN p`, `ALTER TABLE a DROP COLUMN o`},
				"rolled back":    {`CREATE TABLE a(o, x, n, y)`, create, `BEGIN`, `ALTER TABLE a DROP COLUMN o`, `INSERT INTO a VALUES(7, 1, 1)`, `ROLLBACK`},
				"to a savepoint": {`CREATE TABLE a(o, x, n, y)`, create, `SAVEPOINT s`, `ALTER TABLE a DROP COLUMN o`, `INSERT INTO a VALUES(7, 1, 1)`, `ROLLBACK TO s`, `RELEASE s`},
			} {
				t.Run(create+", "+name, func(t *testing.T) { cfaDiffer(t, name, append(before, writes("a")...)) })
			}
			t.Run(create+", beside a TEMP table", func(t *testing.T) {
				cfaDiffer(t, "temp", append(append([]string{`CREATE TABLE a(o, x, n, y)`, `CREATE TEMP TABLE a(o, x, n, y)`, `CREATE UNIQUE INDEX temp.j ON a(o, n) WHERE o IS NULL`,
					`CREATE ` + unique + `INDEX temp.i ON ` + index, `ALTER TABLE main.a DROP COLUMN o`}, writes("temp.a")...), writes("main.a")...))
			})
		}
	}
}
