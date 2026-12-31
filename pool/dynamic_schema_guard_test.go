package pool

import (
	"errors"
	"strings"
	"testing"
)

func TestIsDynamicTenantSchema(t *testing.T) {
	validDynamic := "s_" + strings.Repeat("a", 52)
	validDynamicDigits := "s_" + strings.Repeat("a2b7", 13)

	if !IsDynamicTenantSchema(validDynamic) {
		t.Fatalf("IsDynamicTenantSchema(%q) = false, want true", validDynamic)
	}
	if !IsDynamicTenantSchema(validDynamicDigits) {
		t.Fatalf("IsDynamicTenantSchema(%q) = false, want true", validDynamicDigits)
	}

	for _, nonDynamic := range []string{
		"",
		"studio",
		"library",
		"public",
		"s_short",
		"s_" + strings.Repeat("a", 51),
		"s_" + strings.Repeat("a", 53),
		"s_" + strings.Repeat("0", 52), // '0' is not RFC 4648 base32
		"s_" + strings.Repeat("8", 52), // '8' is not RFC 4648 base32
		"s_" + strings.Repeat("A", 52), // uppercase is not canonical lowercase s_<base32>
		"r_" + strings.Repeat("a", 52),
	} {
		if IsDynamicTenantSchema(nonDynamic) {
			t.Errorf("IsDynamicTenantSchema(%q) = true, want false", nonDynamic)
		}
	}
}

func TestValidateSharedSchemaRejectsDynamicTenantSchema(t *testing.T) {
	dynamic := "s_" + strings.Repeat("ab23", 13)
	if err := ValidateSharedSchema(dynamic); !errors.Is(err, ErrDynamicTenantSchemaForbidden) {
		t.Fatalf("ValidateSharedSchema(%q) = %v, want ErrDynamicTenantSchemaForbidden", dynamic, err)
	}
	for _, ok := range []string{"studio", "library", "billing", "app_v1"} {
		if err := ValidateSharedSchema(ok); err != nil {
			t.Errorf("ValidateSharedSchema(%q) = %v, want nil", ok, err)
		}
	}
	if err := ValidateSharedSchema("pg_catalog"); !errors.Is(err, ErrInvalidIdentifier) {
		t.Errorf("ValidateSharedSchema(pg_catalog) = %v, want ErrInvalidIdentifier", err)
	}
}
