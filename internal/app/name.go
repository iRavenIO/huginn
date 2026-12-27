package app

import (
	"context"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/migrate"
	"github.com/iRavenIO/odin/pkg/sealer"
)

// Several installations share the stores. The functions of this file decide which part of each store is this
// installation's, one function for each store. Nothing else in Huginn does.

// openCache opens the cache. Its client puts the installation's prefix before every key; no other code writes it.
func (p *program) openCache() (cache.Client, error) { return cache.Open(p.cacheURL, p.name) }

// database is where Huginn's tables are in the trace store.
func (p *program) database() string { return p.name.Database(product) }

// traceStore keeps the tables of that database.
func (p *program) traceStore() *migrate.TraceStore {
	return migrate.NewTraceStore(p.name, product, p.files, p.settings, p.cache, p.db)
}

// openSealer opens the key service, with the account of the service or with a token.
func (p *program) openSealer() (*sealer.Sealer, error) {
	if p.keyTokenFile != "" {
		return sealer.OpenWithTokenFile(p.keyURL, p.keyTokenFile, p.name)
	}
	return sealer.Open(p.keyURL, p.keyRole, p.name)
}

// ensureStreams makes Huginn's streams of the queue and those of everybody, not Saga's. The credentials in the
// address of the queue choose the account.
func (p *program) ensureStreams(ctx context.Context) error {
	return p.queue.EnsureStreams(ctx, product)
}

// on tells whether a product is part of the installation, by the published entry odin:install.
func (p *program) on(ctx context.Context, name string) (bool, error) { return p.install.On(ctx, name) }

func (p *program) sagaOn(ctx context.Context) (bool, error) { return p.on(ctx, "saga") }
