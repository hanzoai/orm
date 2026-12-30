package db

import (
	"context"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// quietServer answers the statements for which silent says no, and accepts and
// says nothing to the rest.
func quietServer(t *testing.T, silent func(n int32, path string) bool) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	var seen atomic.Int32
	go func() {
		for {
			c, aerr := ln.Accept()
			if aerr != nil {
				return
			}
			go serveNativeZAPConn(c, func(opID string, _ []byte) (uint32, []byte, [][]byte) {
				_, path, ok := strings.Cut(opID, " ")
				if !ok {
					path = opID
				}
				if silent(seen.Add(1), path) {
					<-release
				}
				return http.StatusOK, []byte(`[{"id":"k1","data":{"name":"one"}}]`), nil
			})
		}
	}()
	t.Cleanup(func() { close(release); _ = ln.Close() })
	return ln.Addr().String()
}

func took(t *testing.T, f func() error) time.Duration {
	t.Helper()
	start := time.Now()
	if err := f(); err == nil {
		t.Fatal("a statement the server never answered reported no error")
	}
	return time.Since(start)
}

// A read outside a transaction gives up at ReadTimeout; a write and a read inside
// a transaction keep QueryTimeout.
func TestZapReadTimeoutBoundsReadsOnly(t *testing.T) {
	const read, query = 200 * time.Millisecond, time.Second
	addr := quietServer(t, func(_ int32, path string) bool { return path != "/begin" && path != "/rollback" })
	z, err := NewZapDB(&ZapConfig{Addr: addr, Backend: ZapSQL, ReadTimeout: read, QueryTimeout: query})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = z.Close() })
	ctx := context.Background()
	key := z.NewKey("k", "k1", 0, nil)
	var got map[string]any
	var all []map[string]any
	for name, f := range map[string]func() error{
		"get":   func() error { return z.Get(ctx, key, &got) },
		"list":  func() error { _, err := z.Query("k").GetAll(ctx, &all); return err },
		"first": func() error { _, err := z.Query("k").First(ctx, &got); return err },
		"count": func() error { _, err := z.Query("k").Count(ctx); return err },
		"sum":   func() error { _, err := z.Query("k").Sum(ctx, "n"); return err },
	} {
		if d := took(t, f); d < read || d >= query {
			t.Errorf("%s gave up after %v, want ReadTimeout %v", name, d, read)
		}
	}
	for name, f := range map[string]func() error{
		"put":    func() error { _, err := z.Put(ctx, key, map[string]any{"name": "one"}); return err },
		"delete": func() error { return z.Delete(ctx, key) },
		"read in a transaction": func() error {
			return z.RunInTransaction(ctx, func(tx Transaction) error { return tx.Get(key, &got) }, &TransactionOptions{MaxAttempts: 1})
		},
	} {
		if d := took(t, f); d < query {
			t.Errorf("%s gave up after %v, before QueryTimeout %v", name, d, query)
		}
	}
}

// The first statement is answered and the next is not, as when a server stops
// answering: the unanswered read gives up, and the one after it gets its own
// answer.
func TestZapReadTimeoutLeavesTheNextReadClean(t *testing.T) {
	addr := quietServer(t, func(n int32, _ string) bool { return n == 2 })
	z, err := NewZapDB(&ZapConfig{Addr: addr, Backend: ZapSQL, ReadTimeout: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = z.Close() })
	ctx := context.Background()
	var got map[string]any
	get := func() error { return z.Get(ctx, z.NewKey("k", "k1", 0, nil), &got) }
	if err := get(); err != nil {
		t.Fatal(err)
	}
	if d := took(t, get); d >= time.Second {
		t.Errorf("gave up after %v", d)
	}
	if err := get(); err != nil {
		t.Errorf("the read after it: %v", err)
	}
}

// An answer that arrives after its read gave up is nobody's: the next reads, at
// once and after it arrived, each get their own.
func TestZapALateAnswerReachesNoOtherRead(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tl := &trackedListener{Listener: ln}
	var seen atomic.Int32
	answered := make(chan struct{})
	go func() {
		for {
			c, aerr := tl.Accept()
			if aerr != nil {
				return
			}
			go serveNativeZAPConn(c, func(_ string, _ []byte) (uint32, []byte, [][]byte) {
				name := "own"
				if seen.Add(1) == 1 {
					name = "late"
					time.Sleep(6 * time.Second)
					defer close(answered)
				}
				return http.StatusOK, []byte(`[{"id":"k1","data":{"name":"` + name + `"}}]`), nil
			})
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })

	z, err := NewZapDB(&ZapConfig{Addr: ln.Addr().String(), Backend: ZapSQL, ReadTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = z.Close() })
	var got map[string]any
	get := func() error { return z.Get(context.Background(), z.NewKey("k", "k1", 0, nil), &got) }
	if d := took(t, get); d < 5*time.Second || d >= 6*time.Second {
		t.Fatalf("gave up after %v", d)
	}
	for _, when := range []string{"at once", "after the late answer"} {
		clear(got)
		if err := get(); err != nil || got["name"] != "own" {
			t.Fatalf("%s: %v %v", when, got, err)
		}
		<-answered
		time.Sleep(200 * time.Millisecond)
	}
	tl.mu.Lock()
	defer tl.mu.Unlock()
	if n := len(tl.conns); n < 2 {
		t.Errorf("the connection that was owed an answer was used again (%d connection)", n)
	}
}
