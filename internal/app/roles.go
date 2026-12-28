package app

import (
	"slices"

	"github.com/iRavenIO/odin/pkg/authz"
)

func init() {
	for role, permissions := range rolePermissions() {
		authz.RegisterRole(role, permissions...)
	}
}

// rolePermissions says which permissions each role has.
func rolePermissions() map[string][]string {
	reader := []string{"huginn.catalog.read", "huginn.usage.read", "huginn.ceilings.read", "huginn.jobs.read"}
	developer := append(slices.Clone(reader), "huginn.names.write", "huginn.route.override", "huginn.route.any_model",
		"huginn.route.same_model", "huginn.ceiling.run")
	admin := append(slices.Clone(developer), "huginn.providers.write", "huginn.models.write", "huginn.guards.write",
		"huginn.ceilings.write")
	return map[string][]string{"reader": reader, "developer": developer, "admin": admin, "owner": admin}
}
