package db

import (
	"net"
	"strings"
	"testing"
	"time"

	"github.com/valyala/fasthttp"
	zaphttp "zap-proto.io/http"
)

// A role that may not own the table boots with a missing index left out, and
// does not boot when the table is missing or it cannot read and write it.
func TestZapIndexWithoutOwnership(t *testing.T) {
	for _, c := range []struct {
		name           string
		catalog, ddl   string
		status, create uint32
		ok, indexed    bool
		creates        int
		invalid        bool
	}{
		{name: "index there", catalog: `[{"usable":true,"indexed":true}]`, status: 200, ok: true, indexed: true},
		{name: "owner creates it", catalog: `[{"usable":true,"indexed":false}]`, status: 200, create: 200, ddl: `{"affected":0}`, ok: true, indexed: true, creates: 1},
		{name: "left invalid", catalog: `[{"usable":true,"indexed":false}]`, status: 200, create: 200, ddl: `{"affected":0}`, ok: true, creates: 1, invalid: true},
		{name: "not the owner", catalog: `[{"usable":true,"indexed":false}]`, status: 200, create: 500, ddl: `{"error":"must be owner of table _entities","sqlstate":"42501"}`, ok: true, creates: 1},
		{name: "a privilege short", catalog: `[{"usable":false,"indexed":true}]`, status: 200},
		{name: "no table", catalog: `{"error":"relation \"_entities\" does not exist","sqlstate":"42P01"}`, status: 500},
		{name: "another failure", catalog: `[{"usable":true,"indexed":false}]`, status: 200, create: 500, ddl: `{"error":"disk full","sqlstate":"53100"}`, creates: 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			creates, built := 0, false
			srv := &zaphttp.Server{Handler: func(r *fasthttp.RequestCtx) {
				if strings.HasSuffix(string(r.Path()), "/exec") {
					creates++
					built = c.create == 200 && !c.invalid
					r.SetStatusCode(int(c.create))
					r.SetBodyString(c.ddl)
					return
				}
				r.SetStatusCode(int(c.status))
				if built {
					r.SetBodyString(`[{"usable":true,"indexed":true}]`)
					return
				}
				r.SetBodyString(c.catalog)
			}}
			go func() { _ = srv.Serve(ln) }()
			t.Cleanup(func() { _ = ln.Close() })

			z, err := NewZapDB(&ZapConfig{Addr: ln.Addr().String(), Backend: ZapSQL, QueryTimeout: 5 * time.Second})
			if err != nil {
				t.Fatal(err)
			}
			err = z.Index("users", []string{"email"})
			if (err == nil) != c.ok {
				t.Fatalf("err = %v, want ok = %v", err, c.ok)
			}
			if got := z.indexedPath("users", "email"); got != c.indexed {
				t.Fatalf("indexed = %v, want %v", got, c.indexed)
			}
			if creates != c.creates {
				t.Fatalf("creates = %d, want %d", creates, c.creates)
			}
		})
	}
}
