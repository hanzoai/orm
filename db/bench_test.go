package db

import (
	"context"
	"fmt"
	"testing"
)

type benchRecord struct {
	ID     string   `json:"id"`
	Owner  string   `json:"owner"`
	Email  string   `json:"email"`
	Score  int      `json:"score"`
	Active bool     `json:"active"`
	Tags   []string `json:"tags"`
}

func BenchmarkToJSONFieldName(b *testing.B) {
	inputs := []string{
		"Email",
		"accessTokenHash",
		"Account.TransactionHash",
		"User.Profile.DisplayName",
	}
	b.ReportAllocs()
	for b.Loop() {
		for _, in := range inputs {
			_ = ToJSONFieldName(in)
		}
	}
}

func BenchmarkNewStringID(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		_ = newStringID()
	}
}

func BenchmarkSQLiteQueryBuildSQL(b *testing.B) {
	sdb, err := NewSQLiteDB(&SQLiteDBConfig{Path: ":memory:"})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { sdb.Close() })
	if err := sdb.Index("users", []string{"owner", "email", "score"}); err != nil {
		b.Fatal(err)
	}

	q := sdb.Query("users").
		Filter("Owner=", "hanzo").
		Filter("Email=", "alice@hanzo.ai").
		Filter("Score>", 10).
		Order("-Score").
		Limit(50).
		Offset(10).(*sqliteQuery)

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		sqlStr, args := q.buildSQL()
		if sqlStr == "" || len(args) == 0 {
			b.Fatal("empty sql")
		}
	}
}

func BenchmarkPostgresQueryBuildSQL(b *testing.B) {
	pdb := &PostgresDB{entitiesTbl: `"org_acme"."_entities"`}
	idx := map[string]map[string]bool{
		"users": {"owner": true, "email": true},
	}
	pdb.indexed.Store(&idx)

	q := pdb.Query("users").
		Filter("Owner=", "hanzo").
		Filter("Email=", "alice@hanzo.ai").
		Filter("Score>", 10).
		Order("-Score").
		Limit(50).
		Offset(10).(*pgQuery)

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		sqlStr, args := q.buildSQL()
		if sqlStr == "" || len(args) == 0 {
			b.Fatal("empty sql")
		}
	}
}

func BenchmarkSQLiteGetMulti50(b *testing.B) {
	sdb, err := NewSQLiteDB(&SQLiteDBConfig{Path: ":memory:"})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { sdb.Close() })

	ctx := context.Background()
	keys := make([]Key, 50)
	recs := make([]benchRecord, 50)
	for i := range 50 {
		id := fmt.Sprintf("rec-%03d", i)
		keys[i] = sdb.NewKey("bench_rec", id, 0, nil)
		recs[i] = benchRecord{
			ID:     id,
			Owner:  "hanzo",
			Email:  fmt.Sprintf("u%03d@hanzo.ai", i),
			Score:  i * 10,
			Active: true,
			Tags:   []string{"a", "b"},
		}
	}
	if _, err := sdb.PutMulti(ctx, keys, recs); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		var dst []benchRecord
		if err := sdb.GetMulti(ctx, keys, &dst); err != nil {
			b.Fatal(err)
		}
		if len(dst) != 50 {
			b.Fatalf("got %d", len(dst))
		}
	}
}

func BenchmarkSQLiteQueryGetAll100(b *testing.B) {
	sdb, err := NewSQLiteDB(&SQLiteDBConfig{Path: ":memory:"})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { sdb.Close() })

	ctx := context.Background()
	keys := make([]Key, 100)
	recs := make([]benchRecord, 100)
	for i := range 100 {
		id := fmt.Sprintf("rec-%03d", i)
		keys[i] = sdb.NewKey("bench_rec", id, 0, nil)
		recs[i] = benchRecord{
			ID:     id,
			Owner:  "hanzo",
			Email:  fmt.Sprintf("u%03d@hanzo.ai", i),
			Score:  i * 10,
			Active: true,
			Tags:   []string{"a", "b"},
		}
	}
	if _, err := sdb.PutMulti(ctx, keys, recs); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		var dst []benchRecord
		gotKeys, err := sdb.Query("bench_rec").Filter("Owner=", "hanzo").Limit(100).GetAll(ctx, &dst)
		if err != nil || len(gotKeys) != 100 || len(dst) != 100 {
			b.Fatalf("got keys=%d dst=%d err=%v", len(gotKeys), len(dst), err)
		}
	}
}
