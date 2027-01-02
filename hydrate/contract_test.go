package hydrate

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// One contract, run against each address Open takes. A form that cannot be
// opened is skipped by name.
func TestStoresKeepOneContract(t *testing.T) {
	cluster := os.Getenv("ORM_ZAP_ADDR")
	if cluster == "" {
		cluster = "zap://127.0.0.1:9999"
	}
	for _, form := range []struct{ name, addr string }{
		{"local", filepath.Join(t.TempDir(), "iam.db")},
		{"cluster", cluster},
	} {
		t.Run(form.name, func(t *testing.T) {
			p, err := Open(form.addr)
			if errors.Is(err, ErrNoCluster) {
				t.Skipf("cluster not reached: %v", err)
			}
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = p.Close() })
			contract(t, p)
		})
	}
}

func contract(t *testing.T, p *Planner) {
	ctx := context.Background()
	rec := Record{
		ID: "a-1", Org: "hanzo",
		Fields: map[string]any{"name": "Ada", "n": 2},
		Blobs:  map[string][]byte{"avatar": []byte("face")},
	}
	for want := uint64(1); want <= 2; want++ {
		ver, err := p.Put(ctx, "actors", rec, WriteOpts{})
		if err != nil || ver != want {
			t.Fatalf("put: version %d, %v; want %d", ver, err, want)
		}
	}
	for _, opts := range []ReadOpts{{HydrateBlobs: true}, {HydrateBlobs: true, StrongConsistency: true}} {
		got, ok, err := p.Get(ctx, "actors", ShapeActor, "a-1", opts)
		if err != nil || !ok {
			t.Fatalf("get: %v %v", ok, err)
		}
		if got.Version != 2 || got.Fields["name"] != "Ada" || got.Fields["n"] != 2 || !bytes.Equal(got.Blobs["avatar"], []byte("face")) {
			t.Fatalf("get: %+v", got)
		}
	}
	if _, ok, err := p.Get(ctx, "actors", ShapeActor, "absent", ReadOpts{}); ok || err != nil {
		t.Fatalf("absent: %v %v", ok, err)
	}

	for id, granted := range map[string]bool{"a-1": true, "a-2": false} {
		member := Record{ID: "m-" + id, Org: "hanzo", Fields: map[string]any{"actor_id": id, "list": "weekly"}}
		consent := Record{ID: "c-" + id, Org: "hanzo", Fields: map[string]any{"actor_id": id, "channel": "email", "purpose": "news", "granted": granted}}
		if _, err := p.Put(ctx, "members", member, WriteOpts{}); err != nil {
			t.Fatal(err)
		}
		if _, err := p.Put(ctx, "consent", consent, WriteOpts{}); err != nil {
			t.Fatal(err)
		}
	}
	q := Query{Kind: "members", Org: "hanzo", Filters: map[string]any{"list": "weekly"}}
	got, err := p.QueryAndGate(ctx, q, "hanzo", "email", "news", ReadOpts{})
	if err != nil || len(got) != 1 || got[0].ID != "m-a-1" {
		t.Fatalf("gate: %+v %v", got, err)
	}
}

func TestLocalBlobsRefuseAPath(t *testing.T) {
	dir := localBlobs(t.TempDir())
	if _, err := dir.Get(context.Background(), "../../etc/passwd"); !errors.Is(err, ErrInvalidHash) {
		t.Fatalf("got %v", err)
	}
}

func TestOpenRefusesOtherAddresses(t *testing.T) {
	for _, addr := range []string{"", ":memory:", "http://x"} {
		if _, err := Open(addr); !errors.Is(err, ErrAddress) {
			t.Errorf("%q: %v", addr, err)
		}
	}
}
