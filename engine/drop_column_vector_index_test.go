package engine

import (
	"path/filepath"
	"testing"
)

// TestDropColumnMovesTheVectorColumn: a vector index goes on checking its own
// column when one before it is dropped.
func TestDropColumnMovesTheVectorColumn(t *testing.T) {
	path := filepath.Join(t.TempDir(), "v.musq")
	buildDB(t, path, `CREATE TABLE v(o, e FLOAT32(2), z)`, `CREATE INDEX vi ON v(libsql_vector_idx(e))`)
	n, err := OpenWrite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Discard()
	for _, q := range []string{`ALTER TABLE v DROP COLUMN o`, `INSERT INTO v VALUES(vector('[1,2]'), 'not a vector')`} {
		if err := n.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if err := n.Exec(`INSERT INTO v VALUES('not a vector', vector('[1,2]'))`); err == nil {
		t.Fatal("the index took a text for its vector")
	}
}
