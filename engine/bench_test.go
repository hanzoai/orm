package engine

import (
	"database/sql"
	"fmt"
	"testing"
	"time"

	_ "hanzo.ai/sqlite"
)

func openBenchEngine(b *testing.B) *Engine {
	b.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		b.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	b.Cleanup(func() { db.Close() })

	e := NewEngineWithDB("sqlite", db)
	if err := e.Sync2(new(User), new(Application)); err != nil {
		b.Fatal(err)
	}
	return e
}

func BenchmarkBuilderPostgres(b *testing.B) {
	b.ReportAllocs()
	ids := []string{"a", "b", "c", "d", "e"}
	for b.Loop() {
		bld := NewBuilder("postgres")
		bld.WriteString("SELECT * FROM ")
		bld.WriteString(quoteIdent("users", "postgres"))
		bld.WriteString(" WHERE ")
		conds := []condition{
			Eq("owner", "hanzo"),
			Gt("age", 21),
			In("role", ids),
			Between("score", 10, 100),
			Like("email", "%@hanzo.ai"),
		}
		buildConditions(bld, conds)
		bld.WriteString(" LIMIT ")
		bld.WriteArg(50)
		_ = bld.String()
		_ = bld.Args()
	}
}

func BenchmarkQuoteIdent(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		_ = quoteIdent("organization_members", "postgres")
		_ = quoteIdent("created_at", "sqlite3")
		_ = quoteIdent("display_name", "mysql")
	}
}

func BenchmarkEngineGet(b *testing.B) {
	e := openBenchEngine(b)
	u := &User{Name: "Alice", Email: "alice@hanzo.ai", Age: 30, Status: "active"}
	if _, err := e.Insert(u); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		var got User
		ok, err := e.ID(u.Id).Get(&got)
		if err != nil || !ok {
			b.Fatalf("get failed: ok=%v err=%v", ok, err)
		}
	}
}

func BenchmarkEngineFind100(b *testing.B) {
	e := openBenchEngine(b)
	for i := range 100 {
		_, err := e.Insert(&User{
			Name:   fmt.Sprintf("User-%03d", i),
			Email:  fmt.Sprintf("user-%03d@hanzo.ai", i),
			Age:    20 + (i % 50),
			Status: "active",
		})
		if err != nil {
			b.Fatal(err)
		}
	}

	b.Run("ValueSlice", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var users []User
			if err := e.Where("age >= ?", 20).Desc("age").Limit(100).Find(&users); err != nil {
				b.Fatal(err)
			}
			if len(users) != 100 {
				b.Fatalf("got %d users", len(users))
			}
		}
	})

	b.Run("PtrSlice", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var users []*User
			if err := e.Where("age >= ?", 20).Desc("age").Limit(100).Find(&users); err != nil {
				b.Fatal(err)
			}
			if len(users) != 100 {
				b.Fatalf("got %d users", len(users))
			}
		}
	})
}

func BenchmarkEngineFindJSON100(b *testing.B) {
	e := openBenchEngine(b)
	for i := range 100 {
		_, err := e.Insert(&Application{
			Owner:       "hanzo",
			Name:        fmt.Sprintf("app-%03d", i),
			DisplayName: fmt.Sprintf("App %03d", i),
			GrantTypes:  []string{"authorization_code", "refresh_token", "client_credentials"},
			Enabled:     true,
		})
		if err != nil {
			b.Fatal(err)
		}
	}

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		var apps []Application
		if err := e.Where("owner = ?", "hanzo").Find(&apps); err != nil {
			b.Fatal(err)
		}
		if len(apps) != 100 {
			b.Fatalf("got %d apps", len(apps))
		}
	}
}

func BenchmarkEngineInsertUpdate(b *testing.B) {
	e := openBenchEngine(b)
	u := &User{Name: "Seed", Email: "seed@hanzo.ai", Age: 25, Status: "active"}
	if _, err := e.Insert(u); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		if _, err := e.ID(u.Id).Update(&User{
			Name:      "Updated",
			Age:       25 + (i % 40),
			Status:    "active",
			UpdatedAt: time.Now(),
		}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEngineQueryBytes100(b *testing.B) {
	e := openBenchEngine(b)
	for i := range 100 {
		_, err := e.Insert(&User{
			Name:   fmt.Sprintf("User-%03d", i),
			Email:  fmt.Sprintf("user-%03d@hanzo.ai", i),
			Age:    20 + (i % 50),
			Status: "active",
		})
		if err != nil {
			b.Fatal(err)
		}
	}

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		rows, err := e.Query("SELECT id, name, email, age, status FROM user LIMIT 100")
		if err != nil {
			b.Fatal(err)
		}
		if len(rows) != 100 {
			b.Fatalf("got %d rows", len(rows))
		}
	}
}
