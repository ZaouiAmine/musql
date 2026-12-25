package engine

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
)

// aheadDB is a database whose next commits build a compaction ahead, with its
// open session.
func aheadDB(t *testing.T) (string, *Session) {
	t.Helper()
	if !mergeAheadWanted {
		t.Skip("compactions are not built ahead here")
	}
	was := mergeAheadMin
	mergeAheadMin = 1
	t.Cleanup(func() { mergeAheadMin, mergeSwapHookForTest = was, nil })
	path := filepath.Join(t.TempDir(), "a.musq")
	buildDB(t, path,
		`CREATE TABLE t(id INTEGER PRIMARY KEY, k INT, v TEXT)`,
		`CREATE INDEX tk ON t(k)`,
		`CREATE TABLE w(a INT, b INT, v TEXT, PRIMARY KEY(a, b)) WITHOUT ROWID`,
		`WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM s WHERE i < 20000)
			INSERT INTO t SELECT i, i%97, printf('%060d', i) FROM s`,
		`INSERT INTO w SELECT k, id, v FROM t`)
	s, err := OpenWrite(path)
	if err != nil {
		t.Fatal(err)
	}
	return path, s
}

// aheadWrite is the i-th commit of a run: rows put, patched and removed.
func aheadWrite(t *testing.T, s *Session, i int) {
	t.Helper()
	for _, q := range []string{
		fmt.Sprintf(`INSERT INTO t VALUES(%d, %d, hex(zeroblob(3000)))`, 100000+i, i%97),
		fmt.Sprintf(`UPDATE t SET k = k + 1 WHERE id = %d`, 1+i*7%20000),
		fmt.Sprintf(`DELETE FROM t WHERE id = %d`, 1+i*13%20000),
		fmt.Sprintf(`INSERT OR REPLACE INTO w VALUES(%d, %d, 'n%d')`, i%97, i, i),
		fmt.Sprintf(`DELETE FROM w WHERE a = %d AND b = %d`, i%97, i-50),
	} {
		if err := s.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if _, err := s.Commit(); err != nil {
		t.Fatal(err)
	}
}

func aheadState(t *testing.T, q func(string) (string, error)) string {
	t.Helper()
	var out string
	for _, f := range []string{`SELECT count(*), sum(id), sum(k), sum(length(v)) FROM t`,
		`SELECT k, count(*) FROM t GROUP BY k ORDER BY k`, `SELECT count(*), sum(a*b), min(v), max(v) FROM w`,
		`SELECT b, v FROM w WHERE a = 5 ORDER BY b DESC LIMIT 9`} {
		got, err := q(f)
		if err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		out += got + "\n"
	}
	return out
}

func sessionState(t *testing.T, s *Session) string {
	return aheadState(t, func(q string) (string, error) {
		_, rows, err := s.Query(q, nil)
		return fmt.Sprint(typedRows(rows)), err
	})
}

func fileState(t *testing.T, path string) string {
	t.Helper()
	p, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	return aheadState(t, func(q string) (string, error) {
		_, rows, err := p.Query(q)
		return fmt.Sprint(typedRows(rows)), err
	})
}

func pendingMerge(path string) *mergeAhead {
	mergesAhead.Lock()
	defer mergesAhead.Unlock()
	return mergesAhead.builds[mergeKey(path)]
}

// TestCompactionBuiltAheadKeepsLaterCommits: batches committed while the file
// is built are in the pair the swap leaves, for the session that swapped, one
// already open, and a new reader.
func TestCompactionBuiltAheadKeepsLaterCommits(t *testing.T) {
	path, s := aheadDB(t)
	defer s.Discard()
	other, err := OpenWrite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Discard()
	swaps, during := 0, 0
	mergeSwapHookForTest = func(step int) error {
		if step == 3 {
			swaps++
		}
		return nil
	}
	for i := 0; swaps < 3; i++ {
		if i == 20000 {
			t.Fatalf("%d swaps", swaps)
		}
		was := swaps
		aheadWrite(t, s, i)
		if b := pendingMerge(path); b != nil {
			if during++; during%6 == 0 {
				<-b.done
			}
		}
		if swaps > was {
			want := sessionState(t, s)
			if got := fileState(t, path); got != want {
				t.Fatalf("swap %d: a new reader has\n%.600s\nwant\n%.600s", swaps, got, want)
			}
			if _, err := other.RefreshIfStale(); err != nil {
				t.Fatal(err)
			}
			if got := sessionState(t, other); got != want {
				t.Fatalf("swap %d: an open session has\n%.600s\nwant\n%.600s", swaps, got, want)
			}
		}
	}
}

// TestCompactionBuiltAheadSurvivesACrash: a swap cut before any of its renames
// leaves every commit readable, and no file behind once another has run.
func TestCompactionBuiltAheadSurvivesACrash(t *testing.T) {
	for cut := 1; cut <= 3; cut++ {
		t.Run(fmt.Sprint("before step ", cut), func(t *testing.T) {
			path, s := aheadDB(t)
			crashed := false
			crash := errors.New("crash")
			// What a crash leaves is the files as they are at the cut: they are
			// copied then, since the session goes on.
			dir := t.TempDir()
			copied := filepath.Join(dir, filepath.Base(path))
			mergeSwapHookForTest = func(step int) error {
				if step != cut || crashed {
					return nil
				}
				crashed = true
				es, err := os.ReadDir(filepath.Dir(path))
				if err != nil {
					return err
				}
				for _, e := range es {
					raw, err := os.ReadFile(filepath.Join(filepath.Dir(path), e.Name()))
					if err == nil {
						err = os.WriteFile(filepath.Join(dir, e.Name()), raw, 0o644)
					}
					if err != nil {
						return err
					}
				}
				return crash
			}
			var want string
			for i := 0; !crashed; i++ {
				if i == 20000 {
					t.Fatal("no swap")
				}
				aheadWrite(t, s, i)
				if b := pendingMerge(path); b != nil && i%5 == 0 {
					<-b.done
				}
			}
			want = sessionState(t, s)
			// The process that lived on reads and writes on, whatever the cut left.
			if got := fileState(t, path); got != want {
				t.Fatalf("beside the live session: got\n%.600s\nwant\n%.600s", got, want)
			}
			aheadWrite(t, s, 30000)
			if live := sessionState(t, s); fileState(t, path) != live {
				t.Fatal("a commit after the cut is not in the file")
			}
			s.Discard()
			if got := fileState(t, copied); got != want {
				t.Fatalf("after the crash: got\n%.600s\nwant\n%.600s", got, want)
			}
			// A leftover of each kind, and files that are not ours to remove.
			for _, x := range []string{".segments-1", ".compact-22", ".ddl-3", ".delta-4", ".compact-old", "2.compact-1"} {
				if err := os.WriteFile(copied+x, []byte("x"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := CompactSegmentFile(copied); err != nil {
				t.Fatal(err)
			}
			if got := fileState(t, copied); got != want {
				t.Fatal("the compaction after the crash changed the rows")
			}
			es, _ := os.ReadDir(dir)
			var names []string
			for _, e := range es {
				names = append(names, e.Name())
			}
			if got, want := fmt.Sprint(names), "[a.musq a.musq.compact-old a.musq.lock a.musq2.compact-1]"; got != want {
				t.Fatalf("left %s, want %s", got, want)
			}
		})
	}
}

// TestCompactionBuiltAheadUnderManySessions: sessions commit and read at once
// while files are built and swapped under them; no commit is lost, no reader
// sees a total that was never committed, and the last to close leaves no file.
func TestCompactionBuiltAheadUnderManySessions(t *testing.T) {
	path, s := aheadDB(t)
	for _, q := range []string{`CREATE TABLE a(id INTEGER PRIMARY KEY, n INT)`, `INSERT INTO a VALUES(1, 500), (2, 500)`} {
		if err := s.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Commit(); err != nil {
		t.Fatal(err)
	}
	var swaps, commits atomic.Int64
	mergeSwapHookForTest = func(step int) error {
		if step == 3 {
			swaps.Add(1)
		}
		return nil
	}
	const writers = 4
	stop := make(chan struct{})
	var ws, rs sync.WaitGroup
	for w := range writers {
		ws.Go(func() {
			n, err := OpenWrite(path)
			if err != nil {
				t.Error(err)
				return
			}
			defer func() { n.Discard() }()
			for i := 0; swaps.Load() < 4 && i < 20000; i++ {
				// BeginWriteTxn first, so what is read is the newest state.
				err := n.BeginWriteTxn(false)
				for errors.Is(err, ErrBusy) {
					err = n.BeginWriteTxn(false)
				}
				if err == nil {
					_, err = n.RefreshIfStale()
				}
				for _, q := range []string{
					fmt.Sprintf(`INSERT INTO t VALUES(%d, %d, hex(zeroblob(2000)))`, 1000000*(w+1)+i, w),
					fmt.Sprintf(`UPDATE a SET n = n + (CASE id WHEN 1 THEN %d ELSE -%d END)`, i%7, i%7),
				} {
					if err == nil {
						err = n.Exec(q)
					}
				}
				if err == nil {
					_, err = n.Commit()
				}
				if err != nil {
					t.Errorf("writer %d, commit %d: %v", w, i, err)
					return
				}
				commits.Add(1)
			}
		})
	}
	for range 3 {
		rs.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				p, err := Open(path)
				if err != nil {
					t.Errorf("reader: %v", err)
					return
				}
				_, rows, err := p.Query(`SELECT sum(n), count(*) FROM a`)
				if err != nil || rows[0][0].I != 1000 || rows[0][1].I != 2 {
					t.Errorf("reader: %v, %v", rows, err)
				}
				p.Close()
			}
		})
	}
	ws.Wait()
	close(stop)
	rs.Wait()
	if t.Failed() {
		return
	}
	if swaps.Load() < 4 {
		t.Fatalf("%d swaps in %d commits", swaps.Load(), commits.Load())
	}
	s.Discard()
	p, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	_, rows, err := p.Query(`SELECT count(*), count(DISTINCT id) FROM t WHERE id >= 1000000`)
	if err != nil || rows[0][0].I != commits.Load() || rows[0][1].I != commits.Load() {
		t.Fatalf("%v rows, %v, after %d commits", rows, err, commits.Load())
	}
	es, _ := os.ReadDir(filepath.Dir(path))
	for _, e := range es {
		if n := e.Name(); n != "a.musq" && n != "a.musq.lock" && n != "a.musq.delta" {
			t.Errorf("%s is left", n)
		}
	}
}
