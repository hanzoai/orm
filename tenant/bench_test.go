package tenant

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	_ "hanzo.ai/sqlite"
)

type benchSpace struct {
	ID    string   `db:"id"`
	Slug  string   `db:"slug"`
	Name  string   `db:"name"`
	Seats int64    `db:"seats"`
	Open  bool     `db:"open"`
	Score *float64 `db:"score"`
}

func openBenchTenantDB(b *testing.B) (*DB, context.Context) {
	b.Helper()
	type orgKey struct{}
	sqlDB, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		b.Fatal(err)
	}
	sqlDB.SetMaxOpenConns(1)
	b.Cleanup(func() { sqlDB.Close() })

	spaces := Table{
		Name: "spaces",
		Fields: []Field{
			{Name: "id", Type: Text},
			{Name: "slug", Type: Text},
			{Name: "name", Type: Text},
			{Name: "seats", Type: Int},
			{Name: "open", Type: Bool},
			{Name: "score", Type: Real, Null: true},
		},
		Key:    []string{"id"},
		Unique: [][]string{{"slug"}},
		Index:  [][]string{{"name"}},
	}
	members := Table{
		Name: "members",
		Fields: []Field{
			{Name: "space_id", Type: Text},
			{Name: "user_id", Type: Text},
			{Name: "role", Type: Text},
		},
		Key: []string{"space_id", "user_id"},
	}

	db, err := Open(context.Background(), Config{
		Driver: "sqlite",
		DB:     sqlDB,
		Tables: []Table{spaces, members},
		Tenant: func(ctx context.Context) (string, bool) {
			s, ok := ctx.Value(orgKey{}).(string)
			return s, ok
		},
	})
	if err != nil {
		b.Fatal(err)
	}
	return db, context.WithValue(context.Background(), orgKey{}, "acme")
}

func BenchmarkTenantRenderSelect(b *testing.B) {
	db, _ := openBenchTenantDB(b)
	q := db.Select[benchSpace]("spaces s", "s.id", "s.slug", "s.name", "s.seats").
		Join("members m", Eq("m.space_id", Ref("s.id"))).
		Where(Eq("s.open", true)).
		Where(In("m.role", "owner", "admin", "editor")).
		Where(Gt("s.seats", 2)).
		OrderBy("s.name ASC", "s.id DESC").
		Limit(25).
		Offset(5)

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		bld := newBuild(db.st, "acme")
		sqlText, err := q.render(bld, false)
		if err != nil || sqlText == "" {
			b.Fatalf("render failed: %v", err)
		}
	}
}

func BenchmarkTenantSelectColumnsAndFields(b *testing.B) {
	db, ctx := openBenchTenantDB(b)
	score := 4.5
	for i := range 50 {
		err := db.Insert(ctx, "spaces", benchSpace{
			ID:    fmt.Sprintf("s-%03d", i),
			Slug:  fmt.Sprintf("slug-%03d", i),
			Name:  fmt.Sprintf("Space %03d", i),
			Seats: int64(i + 1),
			Open:  i%2 == 0,
			Score: &score,
		})
		if err != nil {
			b.Fatal(err)
		}
	}

	b.Run("SelectAll50", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			rows, err := db.Select[benchSpace]("spaces").Where(Ge("seats", 1)).OrderBy("id").All(ctx)
			if err != nil || len(rows) != 50 {
				b.Fatalf("got %d err=%v", len(rows), err)
			}
		}
	})

	b.Run("UpsertStruct", func(b *testing.B) {
		b.ReportAllocs()
		s := benchSpace{ID: "s-001", Slug: "slug-001", Name: "Space Updated", Seats: 99, Open: true, Score: &score}
		for b.Loop() {
			if err := db.Upsert(ctx, "spaces", s, "id"); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkTenantEscape(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		_ = Escape(`hello_world%100\test`)
	}
}
