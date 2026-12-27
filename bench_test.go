package orm

import (
	"context"
	"testing"
	"time"

	ormdb "hanzo.ai/orm/db"
)

type benchOrderItem struct {
	SKU   string `json:"sku"`
	Qty   int    `json:"qty"`
	Price int64  `json:"price"`
}

type benchEntity struct {
	Model[benchEntity]

	Currency string           `json:"currency" orm:"default:usd"`
	Status   string           `json:"status" orm:"default:pending"`
	Retries  int              `json:"retries" orm:"default:3"`
	Timeout  time.Duration    `json:"timeout" orm:"default:30s"`
	Active   bool             `json:"active" orm:"default:true"`
	Amount   int64            `json:"amount"`
	Items    []benchOrderItem `json:"items" orm:"serialize"`
	Items_   string           `json:"-"`
	Tags     []string         `json:"tags" orm:"serialize"`
	Tags_    string           `json:"-"`
}

func init() {
	Register[benchEntity]("bench-entity")
}

func BenchmarkNewWithDefaults(b *testing.B) {
	db := newMockDB()
	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		e := New[benchEntity](db)
		if e.Currency != "usd" {
			b.Fatalf("unexpected currency %q", e.Currency)
		}
	}
}

func BenchmarkSerializeDeserializeFields(b *testing.B) {
	db := newMockDB()
	e := New[benchEntity](db)
	e.Items = []benchOrderItem{
		{SKU: "sku-1", Qty: 2, Price: 1500},
		{SKU: "sku-2", Qty: 1, Price: 4200},
	}
	e.Tags = []string{"priority", "enterprise", "us-west"}

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		if err := SerializeFields(e); err != nil {
			b.Fatal(err)
		}
		if err := DeserializeFields(e); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkModelUpdateNoHook(b *testing.B) {
	db := newMockDB()
	e := New[benchEntity](db)
	e.Amount = 1000
	if err := e.Create(); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		e.Amount++
		if err := e.Update(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkModelSQLiteGetPut(b *testing.B) {
	db, err := OpenSQLite(&ormdb.SQLiteDBConfig{Path: ":memory:"})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Close() })

	e := New[benchEntity](db)
	e.SetId("bench-1")
	e.Amount = 9900
	e.Items = []benchOrderItem{{SKU: "sku-1", Qty: 3, Price: 3300}}
	e.Tags = []string{"fast", "orm"}
	if err := e.CreateCtx(context.Background()); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		got, err := Get[benchEntity](db, "bench-1")
		if err != nil {
			b.Fatal(err)
		}
		got.Amount++
		if err := got.UpdateCtx(context.Background()); err != nil {
			b.Fatal(err)
		}
	}
}
