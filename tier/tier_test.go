package tier

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"testing"
	"time"

	"hanzo.ai/orm/db"
)

func init() {
	db.Declare("note", db.Spec{Org: "org", Keep: []string{"title"}})
	db.Declare("click", db.Spec{Home: db.HomeDatastore})
}

type note struct {
	Org       string    `json:"org"`
	Title     string    `json:"title"`
	Body      string    `json:"body"`
	UpdatedAt time.Time `json:"updatedAt"`
}

var old = time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)

const wait = time.Hour

// faults is Files that can fail, and run something in the middle of a move.
type faults struct {
	Files
	put, get, remove error
	onGet            func()
}

func (f *faults) Put(ctx context.Context, name string, data []byte) error {
	if f.put != nil {
		return f.put
	}
	return f.Files.Put(ctx, name, data)
}

func (f *faults) Get(ctx context.Context, name string) ([]byte, error) {
	if hook := f.onGet; hook != nil {
		f.onGet = nil
		hook()
	}
	if f.get != nil {
		return nil, f.get
	}
	return f.Files.Get(ctx, name)
}

func (f *faults) Delete(ctx context.Context, name string) error {
	if f.remove != nil {
		return f.remove
	}
	return f.Files.Delete(ctx, name)
}

// stops is a database whose transactions fail after left of them.
type stops struct {
	db.DB
	left int
}

var errStop = errors.New("stopped")

func (s *stops) RunInTransaction(ctx context.Context, fn func(db.Transaction) error, o *db.TransactionOptions) error {
	if s.left == 0 {
		return errStop
	}
	s.left--
	return s.DB.RunInTransaction(ctx, fn, o)
}

func database(t *testing.T) db.DB {
	t.Helper()
	d, err := db.NewSQLiteDB(&db.SQLiteDBConfig{
		Path:   filepath.Join(t.TempDir(), "service.db"),
		Config: db.SQLiteConfig{MaxOpenConns: 8, MaxIdleConns: 4},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	return d
}

func open(t *testing.T, d db.DB, files Files) *Store {
	t.Helper()
	return New(d, Stores{Files: files, Key: func(context.Context, string) ([]byte, error) {
		return make([]byte, 32), nil
	}})
}

func put(t *testing.T, s *Store, n int, org string) []db.Key {
	t.Helper()
	keys := make([]db.Key, n)
	for i := range keys {
		keys[i] = s.NewKey("note", fmt.Sprintf("%s-%05d", org, i), 0, nil)
		v := note{Org: org, Title: fmt.Sprint(i), Body: "text " + fmt.Sprint(i), UpdatedAt: old}
		if _, err := s.Put(context.Background(), keys[i], v); err != nil {
			t.Fatal(err)
		}
	}
	return keys
}

// short counts the rows that are short.
func shorts(t *testing.T, s *Store) int {
	t.Helper()
	n := 0
	if err := s.walk(context.Background(), "note", func(_ string, raw []byte) error {
		if markOf(raw) != nil {
			n++
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return n
}

// whole checks that every record reads as it was written.
func whole(t *testing.T, s *Store, keys []db.Key) {
	t.Helper()
	for i, k := range keys {
		var got note
		if err := s.Get(context.Background(), k, &got); err != nil {
			t.Fatalf("%s: %v", k.Encode(), err)
		}
		if got.Body != "text "+fmt.Sprint(i) {
			t.Fatalf("%s: %+v", k.Encode(), got)
		}
	}
}

func files(t *testing.T, s *Store) int {
	t.Helper()
	all, err := s.files.List(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	return len(all)
}

func move(t *testing.T, s *Store, want int) {
	t.Helper()
	n, err := s.Move(context.Background(), "note", wait)
	if err != nil || n != want {
		t.Fatalf("moved %d, %v; want %d", n, err, want)
	}
}

func TestMoveAndReadBack(t *testing.T) {
	ctx := context.Background()
	s := open(t, database(t), Dir(t.TempDir()))
	keys := put(t, s, 3, "acme")
	move(t, s, 3)
	if shorts(t, s) != 3 || files(t, s) != 1 {
		t.Fatalf("%d short rows, %d files", shorts(t, s), files(t, s))
	}

	var row map[string]any
	if err := s.DB.Get(ctx, keys[1], &row); err != nil {
		t.Fatal(err)
	}
	if row["body"] != nil || row["title"] != "1" || row["org"] != "acme" {
		t.Fatalf("short row: %v", row)
	}

	if n, err := s.Query("note").Filter("title=", "1").Count(ctx); err != nil || n != 1 {
		t.Fatalf("count by a kept field: %d %v", n, err)
	}
	if _, err := s.Query("note").Filter("body=", "text 1").Count(ctx); !errors.Is(err, ErrArchived) {
		t.Fatalf("filter on a moved field: %v", err)
	}
	var found []note
	if _, err := s.Query("note").Filter("title=", "1").GetAll(ctx, &found); err != nil {
		t.Fatal(err)
	}
	if len(found) != 1 || found[0].Body != "text 1" || shorts(t, s) != 2 {
		t.Fatalf("list: %+v, %d short rows", found, shorts(t, s))
	}
	whole(t, s, keys)
	// Just read, so nothing moves.
	move(t, s, 0)
}

func TestReadInATransaction(t *testing.T) {
	s := open(t, database(t), Dir(t.TempDir()))
	keys := put(t, s, 1, "acme")
	move(t, s, 1)
	err := s.RunInTransaction(context.Background(), func(tx db.Transaction) error {
		var got note
		if err := tx.Get(keys[0], &got); err != nil {
			return err
		}
		if got.Body != "text 0" {
			return fmt.Errorf("got %+v", got)
		}
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
}

// Stopping at any step leaves every record readable and none twice.
func TestMoveStopped(t *testing.T) {
	boom := errors.New("boom")
	for name, fault := range map[string]func(f *faults, d *stops){
		"writing the file": func(f *faults, _ *stops) { f.put = boom },
		"reading it back":  func(f *faults, _ *stops) { f.get = boom },
		"before the first": func(_ *faults, d *stops) { d.left = 0 },
		"half way":         func(_ *faults, d *stops) { d.left = 5 },
	} {
		t.Run(name, func(t *testing.T) {
			f := &faults{Files: Dir(t.TempDir())}
			d := &stops{DB: database(t), left: -1}
			s := open(t, d, f)
			keys := put(t, s, 10, "acme")
			fault(f, d)
			if _, err := s.Move(context.Background(), "note", wait); err == nil {
				t.Fatal("no error")
			}
			f.put, f.get, d.left = nil, nil, -1
			s.forgetCache()
			whole(t, s, keys)
			if n, err := s.Query("note").Count(context.Background()); err != nil || n != 10 {
				t.Fatalf("%d records, %v", n, err)
			}
			s.now = func() time.Time { return time.Now().Add(48 * time.Hour) }
			if err := s.Sweep(context.Background(), "note"); err != nil || files(t, s) != 0 {
				t.Fatalf("%d files left, %v", files(t, s), err)
			}
		})
	}
}

func TestTwoServersMoveTheSameRecords(t *testing.T) {
	d, f := database(t), &faults{Files: Dir(t.TempDir())}
	a := open(t, d, f)
	b := open(t, d, Dir(f.Files.(Dir)))
	keys := put(t, a, 10, "acme")
	// b moves everything between a writing its file and reading it back.
	f.onGet = func() { move(t, b, 10) }
	move(t, a, 0)
	if files(t, a) != 1 || shorts(t, a) != 10 {
		t.Fatalf("%d files, %d short rows", files(t, a), shorts(t, a))
	}
	whole(t, a, keys)
}

func TestWriteDuringMove(t *testing.T) {
	ctx := context.Background()
	f := &faults{Files: Dir(t.TempDir())}
	s := open(t, database(t), f)
	keys := put(t, s, 3, "acme")
	f.onGet = func() {
		if _, err := s.Put(ctx, keys[1], note{Org: "acme", Title: "1", Body: "new", UpdatedAt: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	move(t, s, 2)
	var got note
	if err := s.DB.Get(ctx, keys[1], &got); err != nil || got.Body != "new" {
		t.Fatalf("%+v %v", got, err)
	}
}

func TestCustomerDeletedDuringMove(t *testing.T) {
	ctx := context.Background()
	f := &faults{Files: Dir(t.TempDir())}
	s := open(t, database(t), f)
	keys := put(t, s, 3, "acme")
	other := put(t, s, 2, "beta")
	f.onGet = func() {
		if err := s.Forget(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
	}
	// The move may find its file already deleted.
	if _, err := s.Move(ctx, "note", wait); err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	// Whichever organization was filed first, none of acme's is filed afterwards.
	if err := s.Forget(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	all, err := s.files.List(ctx, digest([]byte("acme"))+"/")
	if err != nil || len(all) != 0 {
		t.Fatalf("acme files: %v %v", all, err)
	}
	if _, err := s.Move(ctx, "note", wait); err != nil {
		t.Fatal(err)
	}
	for _, k := range keys {
		var raw json.RawMessage
		if err := s.DB.Get(ctx, k, &raw); err == nil && markOf(raw) != nil {
			t.Fatalf("%s is archived: %s", k.Encode(), raw)
		}
	}
	if all, err := s.files.List(ctx, digest([]byte("acme"))+"/"); err != nil || len(all) != 0 {
		t.Fatalf("acme files: %v %v", all, err)
	}
	whole(t, s, other)
}

func TestRestoreTenThousand(t *testing.T) {
	s := open(t, database(t), Dir(t.TempDir()))
	keys := put(t, s, 10_000, "acme")
	move(t, s, 10_000)
	if files(t, s) != 10 {
		t.Fatalf("%d files", files(t, s))
	}
	var all []note
	got, err := s.Query("note").GetAll(context.Background(), &all)
	if err != nil || len(got) != len(keys) {
		t.Fatalf("%d, %v", len(got), err)
	}
	if shorts(t, s) != 0 {
		t.Fatalf("%d short rows left", shorts(t, s))
	}
	for _, n := range all {
		if n.Body != "text "+n.Title {
			t.Fatalf("%+v", n)
		}
	}
}

func TestPlanMeasuresBeforeItMoves(t *testing.T) {
	ctx := context.Background()
	s := open(t, database(t), Dir(t.TempDir()))
	put(t, s, 4, "acme")
	lines, err := s.Run(ctx)
	if err != nil || len(lines) != 1 || !lines[0].Measuring || shorts(t, s) != 0 {
		t.Fatalf("%v %v", lines, err)
	}
	s.now = func() time.Time { return time.Now().Add(MinIdle + time.Hour) }
	lines, err = s.Run(ctx)
	if err != nil || lines[0].Idle != 4 || lines[0].Wait != MinIdle || shorts(t, s) != 4 {
		t.Fatalf("%v %v", lines, err)
	}
	if Wait(1) != MaxIdle {
		t.Fatal(Wait(1))
	}
}

func TestOneOrganizationCannotReadAnothersFile(t *testing.T) {
	ctx := context.Background()
	s := open(t, database(t), Dir(t.TempDir()))
	name, err := s.write(ctx, "acme", "note", map[string][]byte{"a": []byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.open(ctx, "beta", "note", name); !errors.Is(err, ErrCorrupt) {
		t.Fatal(err)
	}
}

func TestSQLRefusesAnEvent(t *testing.T) {
	ctx := context.Background()
	d := database(t)
	key := d.NewKey("click", "c1", 0, nil)
	if _, err := d.Put(ctx, key, note{}); !errors.Is(err, db.ErrHome) {
		t.Fatalf("put: %v", err)
	}
	if _, err := d.CreateIfAbsent(ctx, key, note{}); !errors.Is(err, db.ErrHome) {
		t.Fatalf("create: %v", err)
	}
	err := d.RunInTransaction(ctx, func(tx db.Transaction) error {
		_, err := tx.Put(key, note{})
		return err
	}, nil)
	if !errors.Is(err, db.ErrHome) {
		t.Fatalf("transaction: %v", err)
	}
}

type session struct {
	Ends time.Time `json:"ends"`
}

// Get, Put and Query reach an event's home by themselves.
func TestEventsGoToTheirHome(t *testing.T) {
	ctx := context.Background()
	d, err := db.NewSQLiteDB(&db.SQLiteDBConfig{Path: filepath.Join(t.TempDir(), "events.db"), Events: true})
	if err != nil {
		t.Fatal(err)
	}
	sql := database(t)
	s := New(sql, Stores{Events: d})
	key := s.NewKey("click", "c1", 0, nil)
	if _, err := s.Put(ctx, key, note{Title: "a"}); err != nil {
		t.Fatal(err)
	}
	var got note
	if err := s.Get(ctx, key, &got); err != nil || got.Title != "a" {
		t.Fatalf("%+v %v", got, err)
	}
	if n, err := s.Query("click").Filter("title=", "a").Count(ctx); err != nil || n != 1 {
		t.Fatalf("%d %v", n, err)
	}
	if err := sql.Get(ctx, key, &got); !errors.Is(err, db.ErrNoSuchEntity) {
		t.Fatalf("sql holds the event: %v", err)
	}
	if _, err := New(sql, Stores{}).Put(ctx, key, got); !errors.Is(err, db.ErrHome) {
		t.Fatalf("no datastore: %v", err)
	}
}

func TestExpiredRecordsAreDeletedForGood(t *testing.T) {
	db.Declare("session", db.Spec{Dead: func(raw []byte, now time.Time) bool {
		var v session
		return json.Unmarshal(raw, &v) == nil && now.After(v.Ends)
	}})
	ctx := context.Background()
	s := New(database(t), Stores{})
	over, live := s.NewKey("session", "s1", 0, nil), s.NewKey("session", "s2", 0, nil)
	for key, ends := range map[db.Key]time.Time{over: old, live: time.Now().Add(time.Hour)} {
		if _, err := s.Put(ctx, key, session{ends}); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := s.Expire(ctx, "session"); err != nil || n != 1 {
		t.Fatalf("%d %v", n, err)
	}
	var got session
	if err := s.Get(ctx, over, &got); !errors.Is(err, db.ErrNoSuchEntity) {
		t.Fatalf("over: %v", err)
	}
	if err := s.Get(ctx, live, &got); err != nil {
		t.Fatalf("live: %v", err)
	}
}

// An event table moves once: a report changes nothing, and rows are deleted
// only after every one is in the datastore.
func TestDrain(t *testing.T) {
	db.Declare("visit", db.Spec{})
	ctx := context.Background()
	sql := database(t)
	for i := range 250 {
		row := map[string]string{"createdTime": "2026-01-0" + fmt.Sprint(1+i%3) + "T00:00:00Z"}
		if _, err := sql.Put(ctx, sql.NewKey("visit", fmt.Sprintf("v%03d", i), 0, nil), row); err != nil {
			t.Fatal(err)
		}
	}
	db.Declare("visit", db.Spec{Home: db.HomeDatastore})
	events, err := db.NewSQLiteDB(&db.SQLiteDBConfig{Path: filepath.Join(t.TempDir(), "events.db"), Events: true})
	if err != nil {
		t.Fatal(err)
	}
	r, err := Drain(ctx, sql, events, "visit", false)
	if err != nil || r.Complete() || r.Copied != 0 || r.Deleted != 0 || len(r.Days) != 3 {
		t.Fatalf("report: %v %v", r, err)
	}
	r, err = Drain(ctx, sql, events, "visit", true)
	if err != nil || !r.Complete() || r.Copied != 250 || r.Deleted != 250 {
		t.Fatalf("apply: %v %v", r, err)
	}
	if n, err := sql.Query("visit").Count(ctx); err != nil || n != 0 {
		t.Fatalf("%d left in sql, %v", n, err)
	}
}
