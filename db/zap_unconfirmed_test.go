package db

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

type sqlStater interface{ SQLState() string }

type zapTestAct func(path string, body []byte, tl *trackedListener, stop <-chan struct{}) (uint32, []byte)

// server is a hanzo/sql stand-in whose answer to each statement is act's.
func server(t *testing.T, act zapTestAct) (*ZapDB, *trackedListener) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tl := &trackedListener{Listener: ln}
	stop := make(chan struct{})
	go func() {
		for {
			c, aerr := tl.Accept()
			if aerr != nil {
				return
			}
			go serveNativeZAPConn(c, func(opID string, payload []byte) (uint32, []byte, [][]byte) {
				_, path, ok := strings.Cut(opID, " ")
				if !ok {
					path = opID
				}
				status, resp := act(path, payload, tl, stop)
				if status == 0 {
					status = http.StatusOK
				}
				return status, resp, nil
			})
		}
	}()
	t.Cleanup(func() { close(stop); _ = ln.Close() })
	z, err := NewZapDB(&ZapConfig{Addr: ln.Addr().String(), Backend: ZapSQL, QueryTimeout: 300 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = z.Close() })
	return z, tl
}

func silence(_ string, _ []byte, _ *trackedListener, stop <-chan struct{}) (uint32, []byte) {
	<-stop
	return 0, nil
}

func drop(_ string, _ []byte, tl *trackedListener, _ <-chan struct{}) (uint32, []byte) {
	tl.dropAll()
	return 0, nil
}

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
	for how, act := range map[string]zapTestAct{"silent": silence, "dropped": drop} {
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
	z, _ := server(t, func(_ string, _ []byte, tl *trackedListener, _ <-chan struct{}) (uint32, []byte) {
		_ = tl.Close()
		tl.dropAll()
		return 0, nil
	})
	unknown(t, "put", writesOf(z)["put"](), true)
}

func TestZapWhatTheServerAnswers(t *testing.T) {
	for _, c := range []struct {
		status  uint32
		body    string
		unknown bool
	}{
		{500, `{"error":"x","sqlstate":"08007"}`, true},
		{502, `bad gateway`, true},
		{500, `{"error":"x","sqlstate":"25006"}`, false},
		{400, `{"error":"x","sqlstate":"23505"}`, false},
		{400, `{"error":"x"}`, false},
	} {
		z, _ := server(t, func(_ string, _ []byte, _ *trackedListener, _ <-chan struct{}) (uint32, []byte) {
			return c.status, []byte(c.body)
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
		act     zapTestAct
		unknown bool
	}{
		{"/commit", silence, true},
		{"/commit", drop, true},
		{"/exec", silence, false},
	} {
		z, _ := server(t, func(path string, body []byte, tl *trackedListener, stop <-chan struct{}) (uint32, []byte) {
			if path == c.at {
				return c.act(path, body, tl, stop)
			}
			return http.StatusOK, []byte(`[]`)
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
	for how, act := range map[string]zapTestAct{
		"silent": silence, "dropped": drop,
		"refused": func(_ string, _ []byte, _ *trackedListener, _ <-chan struct{}) (uint32, []byte) {
			return 500, []byte(`{"error":"relation secret_table","sqlstate":"08007"}`)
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
		z, _ := server(t, func(_ string, _ []byte, _ *trackedListener, _ <-chan struct{}) (uint32, []byte) {
			return 400, []byte(body)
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
	z, _ := server(t, func(path string, _ []byte, tl *trackedListener, _ <-chan struct{}) (uint32, []byte) {
		if path == "/exec" {
			tl.dropAll()
			return 0, nil
		}
		return http.StatusOK, []byte(`[]`)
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
