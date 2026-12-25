package db

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/valyala/fasthttp"
)

// An index that is there and valid costs one read of the catalog and no DDL, one
// that is missing is created, and an invalid one is left alone and not used.
func TestZapIndexReadsTheCatalogBeforeItWrites(t *testing.T) {
	var ddl []string
	var reads int
	z, _ := server(t, func(path string, c *fasthttp.RequestCtx, _ *trackedListener, _ <-chan struct{}) {
		var in struct{ SQL string }
		_ = json.Unmarshal(c.PostBody(), &in)
		if path == "/query" {
			reads++
			c.SetBodyString(`[{"name":"idx_users_email","valid":"true"},{"name":"idx_users_name","valid":"false"}]`)
			return
		}
		ddl = append(ddl, in.SQL)
		c.SetBodyString(`{}`)
	})
	for range 2 {
		if err := z.Index("users", []string{"email", "name", "phone"}); err != nil {
			t.Fatal(err)
		}
	}
	if len(ddl) != 1 || !strings.Contains(ddl[0], `"idx_users_phone"`) {
		t.Errorf("statements: %q", ddl)
	}
	got := []bool{z.indexedPath("users", "email"), z.indexedPath("users", "name"), z.indexedPath("users", "phone")}
	if !reflect.DeepEqual(got, []bool{true, false, true}) {
		t.Errorf("used: %v", got)
	}
	if reads != 2 {
		t.Errorf("catalog read %d times", reads)
	}
}
