package tenant

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
)

func TestOpenRejectsDynamicTenantSchema(t *testing.T) {
	dynamic := "s_" + strings.Repeat("a2b7", 13)
	if !IsDynamicTenantSchema(dynamic) {
		t.Fatalf("IsDynamicTenantSchema(%q) = false, want true", dynamic)
	}
	if IsDynamicTenantSchema("studio") {
		t.Fatal("IsDynamicTenantSchema(studio) = true, want false")
	}

	_, err := Open(context.Background(), Config{
		Driver: "pgx",
		DB:     &sql.DB{},
		Schema: dynamic,
		Tables: []Table{
			{
				Name:   "items",
				Fields: []Field{{Name: "id", Type: Text}},
				Key:    []string{"id"},
			},
		},
		Tenant: func(context.Context) (string, bool) { return "acme", true },
	})
	if !errors.Is(err, ErrDynamicTenantSchemaForbidden) {
		t.Fatalf("Open with dynamic schema %q = %v, want ErrDynamicTenantSchemaForbidden", dynamic, err)
	}
}

func TestProvisionRejectsDynamicTenantSchema(t *testing.T) {
	dynamic := "s_" + strings.Repeat("c3d5", 13)
	if err := Provision(context.Background(), nil, dynamic, "studio"); !errors.Is(err, ErrDynamicTenantSchemaForbidden) {
		t.Fatalf("Provision with dynamic login %q = %v, want ErrDynamicTenantSchemaForbidden", dynamic, err)
	}
	if err := Provision(context.Background(), nil, "studio", dynamic); !errors.Is(err, ErrDynamicTenantSchemaForbidden) {
		t.Fatalf("Provision with dynamic database %q = %v, want ErrDynamicTenantSchemaForbidden", dynamic, err)
	}
}
