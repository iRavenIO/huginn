package app

import (
	"strings"
	"testing"

	_ "github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/stretchr/testify/require"
)

func TestRoles_MatchSpec(t *testing.T) {
	all, developer, none := "owner admin developer reader", "owner admin developer", "owner admin"
	for permission, holders := range map[string]string{
		"huginn.catalog.read": all, "huginn.usage.read": all, "huginn.ceilings.read": all, "huginn.jobs.read": all,
		"huginn.names.write": developer, "huginn.route.override": developer, "huginn.route.any_model": developer,
		"huginn.route.same_model": developer,
		"huginn.ceiling.run":      developer,
		"huginn.providers.write":  none, "huginn.models.write": none, "huginn.guards.write": none, "huginn.ceilings.write": none,
	} {
		for _, role := range []string{"owner", "admin", "developer", "reader"} {
			require.Equal(t, strings.Contains(" "+holders+" ", " "+role+" "), authz.RoleHolds(role, permission), "%s %s", role, permission)
		}
	}
}

// The table of the roles and their permissions, written out here and not read from the code.
func TestErrorCodes_MatchSpec(t *testing.T) {
	for code, status := range map[string]int{
		"name_not_found": 404, "model_unavailable": 503, "upstream_error": 502, "upstream_timeout": 504,
		"ceiling_reached": 429, "rate_limited": 429, "meter_unavailable": 503, "price_missing": 503, "guard_refused": 400,
		"rule_refused": 403, "override_not_allowed": 403, "body_too_large": 413, "in_use": 409, "catalogue_invalid": 400,
	} {
		require.Equal(t, status, errs.New(code).Status, code)
	}
}
