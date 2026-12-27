package compat

import (
	"fmt"
	"testing"
)

// TestSubqueryCursorNativeCodeClosed: a subquery run again for each outer row,
// whose index native code does not seek (the last day first) and whose cursor
// it opens and closes itself. One key holds over half the table, so its rows
// are a list built by a scan where another key's are read in the segment.
func TestSubqueryCursorNativeCodeClosed(t *testing.T) {
	m, c := openJournalModePair(t, true)
	for _, s := range []string{
		`CREATE TABLE doc(id INTEGER PRIMARY KEY, kind INT, day INT, v TEXT)`,
		`CREATE INDEX doc_kind_day ON doc(kind, day)`,
		`WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 300)
			INSERT INTO doc SELECT n, CASE WHEN n % 4 THEN 2 ELSE n % 20 END, n % 3, 'v' || n FROM s`,
		`CREATE TABLE kind(kid INTEGER PRIMARY KEY, code INT)`,
		`INSERT INTO kind VALUES(1, 4), (2, 2), (3, 8), (4, 99), (5, 2), (6, NULL), (7, 0), (8, 2), (9, 12), (10, 3)`,
		`VACUUM`,
	} {
		mustExec(t, c, s)
		mustExec(t, m, s)
	}
	n, bad := 0, 0
	for _, form := range []string{
		"(SELECT max(x.id) FROM doc x WHERE x.kind = k.code AND %s AND %s)",
		"(SELECT max(x.day) FROM doc x WHERE x.kind = k.code AND %s AND %s)",
		"(SELECT x.id FROM doc x WHERE x.kind = k.code AND %s AND %s ORDER BY x.day DESC LIMIT 1)",
		"(SELECT x.id FROM doc x WHERE x.kind = k.code AND %s AND %s ORDER BY x.day DESC, x.id LIMIT 1)",
		"(SELECT x.id FROM doc x WHERE x.kind = k.code AND %s AND %s ORDER BY x.id DESC LIMIT 1)",
	} {
		for _, term := range []string{"random() IS NOT NULL", "json_array(x.v) IS NOT NULL", "x.v COLLATE NOCASE > 'V3'", "1"} {
			for _, bound := range []string{"x.id < 50", "x.id > 200", "x.day < 2", "1"} {
				q := "SELECT k.kid, " + fmt.Sprintf(form, term, bound) + " FROM kind k ORDER BY 1"
				n++
				if want, got := typedRows(c, q), typedRows(m, q); want != got {
					if bad++; bad <= 5 {
						t.Errorf("%s\n C     %.300s\n musql %.300s", q, want, got)
					}
				}
			}
		}
	}
	t.Logf("%d of %d statements differ from C", bad, n)
}
