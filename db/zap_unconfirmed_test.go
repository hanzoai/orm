package db

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/valyala/fasthttp"
	zaphttp "zap-proto.io/http"
)

type sqlStater interface{ SQLState() string }

// server is a hanzo/sql stand-in whose answer to each statement is act's.
func server(t *testing.T, act func(path string, c *fasthttp.RequestCtx, tl *trackedListener, stop <-chan struct{})) (*ZapDB, *trackedListener) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tl := &trackedListener{Listener: ln}
	stop := make(chan struct{})
	srv := &zaphttp.Server{Handler: func(c *fasthttp.RequestCtx) { act(string(c.Path()), c, tl, stop) }}
	go func() { _ = srv.Serve(tl) }()
	t.Cleanup(func() { close(stop); _ = ln.Close() })
	z, err := NewZapDB(&ZapConfig{Addr: ln.Addr().String(), Backend: ZapSQL, QueryTimeout: 300 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	return z, tl
}

func silence(_ string, _ *fasthttp.RequestCtx, _ *trackedListener, stop <-chan struct{}) { <-stop }

func drop(_ string, _ *fasthttp.RequestCtx, tl *trackedListener, _ <-chan struct{}) { tl.dropAll() }

func writesOf(z *ZapDB) map[string]func() error {
	ctx := context.Background()
	key := z.NewKey("k", "k1", 0, nil)
	row := map[string]any{"name": "one"}
	return map[string]func() error{
		"put":    func() error { _, err := z.Put(ctx, key, row); return err },
		"delete": func() error { return z.Delete(ctx, key) },
		"create": func() error { _, err := z.CreateIfAbsent(ctx, key, row); return err },
	}
}

func unknown(t *testing.T, name string, err error, want bool) {
	t.Helper()
	if err == nil {
		t.Errorf("%s: no error", name)
		return
	}
	var state sqlStater
	if got := errors.Is(err, ErrUnconfirmed); got != want || got && (!errors.As(err, &state) || state.SQLState() != "08007") {
		t.Errorf("%s: unconfirmed=%v, want %v: %v", name, got, want, err)
	}
}

func TestZapAWriteSentAndNotAnsweredIsUnconfirmed(t *testing.T) {
	for how, act := range map[string]func(string, *fasthttp.RequestCtx, *trackedListener, <-chan struct{}){"silent": silence, "dropped": drop} {
		z, _ := server(t, act)
		for name, write := range writesOf(z) {
			unknown(t, how+" "+name, write(), true)
		}
		var got map[string]any
		unknown(t, how+" read", z.Get(context.Background(), z.NewKey("k", "k1", 0, nil), &got), false)
	}
}

func TestZapAWriteThatWasNeverSentIsNotUnconfirmed(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	z, err := NewZapDB(&ZapConfig{Addr: addr, Backend: ZapSQL})
	if err != nil {
		t.Fatal(err)
	}
	for name, write := range writesOf(z) {
		unknown(t, "refused "+name, write(), false)
	}

	z, _ = server(t, silence)
	over, cancel := context.WithCancel(context.Background())
	cancel()
	unknown(t, "context over", z.Delete(over, z.NewKey("k", "k1", 0, nil)), false)

	z.transport.SetDialContext(dialer(func(ctx context.Context, _, _ string) (net.Conn, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}))
	unknown(t, "deadline waiting for a connection", z.Delete(context.Background(), z.NewKey("k", "k1", 0, nil)), false)
}

// The first send ends without a reply and the second finds no server: the first
// may have been applied.
func TestZapALostFirstSendIsUnconfirmed(t *testing.T) {
	z, _ := server(t, func(_ string, _ *fasthttp.RequestCtx, tl *trackedListener, _ <-chan struct{}) {
		_ = tl.Close()
		tl.dropAll()
	})
	unknown(t, "put", writesOf(z)["put"](), true)
}

func TestZapWhatTheServerAnswers(t *testing.T) {
	for _, c := range []struct {
		status  int
		body    string
		unknown bool
	}{
		{500, `{"error":"x","sqlstate":"08007"}`, true},
		{502, `bad gateway`, true},
		{500, `{"error":"x","sqlstate":"25006"}`, false},
		{400, `{"error":"x","sqlstate":"23505"}`, false},
		{400, `{"error":"x"}`, false},
	} {
		z, _ := server(t, func(_ string, ctx *fasthttp.RequestCtx, _ *trackedListener, _ <-chan struct{}) {
			ctx.SetStatusCode(c.status)
			ctx.SetBodyString(c.body)
		})
		for name, write := range writesOf(z) {
			err := write()
			unknown(t, c.body+" "+name, err, c.unknown)
			var state sqlStater
			if c.body == `{"error":"x","sqlstate":"25006"}` && (!errors.As(err, &state) || state.SQLState() != "25006") {
				t.Errorf("%s: the state is not carried: %v", name, err)
			}
		}
	}
}

// Only the commit of a transaction can be unconfirmed: a statement before it is
// rolled back with its connection.
func TestZapInATransactionOnlyTheCommitIsUnconfirmed(t *testing.T) {
	for _, c := range []struct {
		at      string
		act     func(string, *fasthttp.RequestCtx, *trackedListener, <-chan struct{})
		unknown bool
	}{
		{"/commit", silence, true},
		{"/commit", drop, true},
		{"/exec", silence, false},
	} {
		z, _ := server(t, func(path string, ctx *fasthttp.RequestCtx, tl *trackedListener, stop <-chan struct{}) {
			if path == c.at {
				c.act(path, ctx, tl, stop)
				return
			}
			ctx.SetStatusCode(200)
			ctx.SetBodyString(`[]`)
		})
		err := z.RunInTransaction(context.Background(), func(tx Transaction) error {
			_, err := tx.Put(z.NewKey("k", "k1", 0, nil), map[string]any{"name": "one"})
			return err
		}, &TransactionOptions{MaxAttempts: 1})
		unknown(t, "silent or dropped at "+c.at, err, c.unknown)
	}
}

// With a Report the database's words and addresses go there and nowhere else,
// and the error still says what kind it is.
func TestZapReportKeepsTheDatabaseTextOutOfTheError(t *testing.T) {
	for how, act := range map[string]func(string, *fasthttp.RequestCtx, *trackedListener, <-chan struct{}){
		"silent": silence, "dropped": drop,
		"refused": func(_ string, c *fasthttp.RequestCtx, _ *trackedListener, _ <-chan struct{}) {
			c.SetStatusCode(500)
			c.SetBodyString(`{"error":"relation secret_table","sqlstate":"08007"}`)
		},
	} {
		z, _ := server(t, act)
		var reported []string
		z.cfg.Report = func(err error) { reported = append(reported, err.Error()) }
		var got map[string]any
		errs := map[string]error{"get": z.Get(context.Background(), z.NewKey("k", "k1", 0, nil), &got)}
		for name, write := range writesOf(z) {
			errs[name] = write()
		}
		for name, err := range errs {
			if err == nil || strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "127.0.0.1") {
				t.Errorf("%s %s: %v", how, name, err)
			}
			if name != "get" {
				unknown(t, how+" "+name, err, true)
			}
		}
		if len(reported) == 0 {
			t.Errorf("%s: nothing reported", how)
		}
	}
}

// The datastore quotes the statement in its messages, so only the code of one is
// reported.
func TestZapReportOfADatastoreErrorIsItsCode(t *testing.T) {
	for _, body := range []string{
		`{"error":"Code: 62. DB::Exception: Syntax error near 'secret-value'"}`,
		`{"error":"near 'secret-value'","code":62}`,
	} {
		z, _ := server(t, func(_ string, c *fasthttp.RequestCtx, _ *trackedListener, _ <-chan struct{}) {
			c.SetStatusCode(400)
			c.SetBodyString(body)
		})
		z.cfg.Backend = ZapDatastore
		var reported []string
		z.cfg.Report = func(err error) { reported = append(reported, err.Error()) }
		err := z.sqlError("put", 400, []byte(body))
		if len(reported) != 1 || reported[0] != "db: zap sql put: status 400: code 62" || strings.Contains(err.Error(), "secret") {
			t.Errorf("%q %v", reported, err)
		}
	}
}

// A connection lost inside a transaction is reported once.
func TestZapALostTransactionIsReportedOnce(t *testing.T) {
	z, _ := server(t, func(path string, c *fasthttp.RequestCtx, tl *trackedListener, _ <-chan struct{}) {
		if path == "/exec" {
			tl.dropAll()
			return
		}
		c.SetStatusCode(200)
		c.SetBodyString(`[]`)
	})
	reports := 0
	z.cfg.Report = func(error) { reports++ }
	err := z.RunInTransaction(context.Background(), func(tx Transaction) error {
		_, err := tx.Put(z.NewKey("k", "k1", 0, nil), map[string]any{"name": "one"})
		return err
	}, &TransactionOptions{MaxAttempts: 1})
	if !errors.Is(err, ErrSerializationFailure) || reports != 1 {
		t.Errorf("%d reports, %v", reports, err)
	}
}
