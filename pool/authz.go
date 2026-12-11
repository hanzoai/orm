package pool

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// ErrUnauthorizedTenant is returned fail-closed when a TenantAuthorizer,
// RoleResolver, or RequireRole policy denies access to a tenant/schema BEFORE
// any semaphore slot or physical database connection is acquired.
var ErrUnauthorizedTenant = errors.New("pool: unauthorized tenant access")

// TenantAuthRequest identifies the target pool, logical tenant, and schema for
// a pre-acquire authorization or role-resolution check.
type TenantAuthRequest struct {
	Pool   Key
	Tenant string
	Schema string
}

// TenantAuthDecision is returned by a TenantAuthorizer when access is allowed.
// If Role is non-empty, WithTenantTx validates it with QuoteRole and enforces
// transaction-local `SET LOCAL ROLE "<role>"` before executing user SQL.
type TenantAuthDecision struct {
	Role string
}

// TenantAuthorizer authorizes whether ctx is permitted to access req.Tenant and
// req.Schema on req.Pool BEFORE any pool slot or database connection is
// acquired. Returning a non-nil error rejects access fail-closed.
//
// An authorizer may also return a least-privilege PostgreSQL role name in
// TenantAuthDecision.Role to enforce database-level RBAC in addition to
// `SET LOCAL search_path`.
type TenantAuthorizer func(ctx context.Context, req TenantAuthRequest) (TenantAuthDecision, error)

// RoleResolver resolves the least-privilege PostgreSQL role to assume via
// `SET LOCAL ROLE "<role>"` for a tenant/schema transaction. Returning an empty
// role leaves the session on the pool's login role unless Config.RequireRole is
// true, in which case WithTenantTx fails closed.
type RoleResolver func(ctx context.Context, req TenantAuthRequest) (string, error)

// ValidateRole strictly validates a PostgreSQL role identifier for safe use in
// `SET LOCAL ROLE "<role>"`.
//
// In addition to ValidateIdent, ValidateRole rejects PostgreSQL predefined
// system roles (`pg_*`) and reserved SQL role keywords (`none`, `public`,
// `current_user`, `current_role`, `session_user`) that could bypass least-
// privilege role switching or escalate back to the session login user.
func ValidateRole(role string) error {
	if err := ValidateIdent(role); err != nil {
		return err
	}
	lower := strings.ToLower(role)
	if strings.HasPrefix(lower, "pg_") {
		return fmt.Errorf("%w: reserved system role %q", ErrInvalidIdentifier, role)
	}
	switch lower {
	case "none", "public", "current_user", "current_role", "session_user":
		return fmt.Errorf("%w: reserved SQL role keyword %q", ErrInvalidIdentifier, role)
	}
	return nil
}

// QuoteRole validates role with ValidateRole and returns it wrapped in
// PostgreSQL double quotes for safe interpolation into `SET LOCAL ROLE`.
func QuoteRole(role string) (string, error) {
	if err := ValidateRole(role); err != nil {
		return "", err
	}
	return `"` + role + `"`, nil
}

// StaticRoleMap returns a RoleResolver backed by an immutable copy of
// tenantToRole. Lookups use req.Tenant (falling back to req.Schema when
// req.Tenant is empty) and fail closed with ErrUnauthorizedTenant if no role is
// registered for the tenant.
func StaticRoleMap(tenantToRole map[string]string) RoleResolver {
	cloned := make(map[string]string, len(tenantToRole))
	for k, v := range tenantToRole {
		cloned[k] = v
	}
	return func(_ context.Context, req TenantAuthRequest) (string, error) {
		lookup := req.Tenant
		if lookup == "" {
			lookup = req.Schema
		}
		role, ok := cloned[lookup]
		if !ok || role == "" {
			return "", fmt.Errorf("%w: no role mapped for tenant %q", ErrUnauthorizedTenant, lookup)
		}
		return role, nil
	}
}

func wrapUnauthorized(err error) error {
	if errors.Is(err, ErrUnauthorizedTenant) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrUnauthorizedTenant, err)
}

func authorizeAcquire(ctx context.Context, key Key, cfg Config, tenant, schema string) error {
	if cfg.TenantAuthorizer == nil {
		return nil
	}
	_, err := cfg.TenantAuthorizer(ctx, TenantAuthRequest{
		Pool:   key,
		Tenant: tenant,
		Schema: schema,
	})
	if err != nil {
		return wrapUnauthorized(err)
	}
	return nil
}

func authorizeTenantTx(ctx context.Context, key Key, cfg Config, tenant, schema string) (quotedSchema, quotedRole string, authzFailed bool, err error) {
	quotedSchema, err = QuoteSchema(schema)
	if err != nil {
		return "", "", false, err
	}

	req := TenantAuthRequest{
		Pool:   key,
		Tenant: tenant,
		Schema: schema,
	}

	var role string
	if cfg.TenantAuthorizer != nil {
		dec, authErr := cfg.TenantAuthorizer(ctx, req)
		if authErr != nil {
			return "", "", true, wrapUnauthorized(authErr)
		}
		role = dec.Role
	}

	if cfg.RoleResolver != nil {
		resolved, resErr := cfg.RoleResolver(ctx, req)
		if resErr != nil {
			return "", "", true, wrapUnauthorized(resErr)
		}
		if role != "" && resolved != "" && role != resolved {
			return "", "", true, fmt.Errorf("%w: conflicting roles %q and %q for tenant %q", ErrUnauthorizedTenant, role, resolved, tenant)
		}
		if role == "" {
			role = resolved
		}
	}

	if cfg.RequireRole && role == "" {
		return "", "", true, fmt.Errorf("%w: RequireRole is enabled but no role was resolved for tenant %q (schema %q)", ErrUnauthorizedTenant, tenant, schema)
	}

	if role != "" {
		quotedRole, err = QuoteRole(role)
		if err != nil {
			return "", "", true, err
		}
	}

	return quotedSchema, quotedRole, false, nil
}
