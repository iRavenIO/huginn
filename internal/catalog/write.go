package catalog

import (
	"context"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/store"
)

// Write makes one write of the catalogue for another service of Huginn, as every write is made: validated,
// written only if nobody else wrote meanwhile, published and recorded. The caller of ctx is who did it.
func (s *Service) Write(ctx context.Context, kind, id string, op func(domain.Rows) ([]store.Change, error)) error {
	return s.write(ctx, kind, id, op)
}
