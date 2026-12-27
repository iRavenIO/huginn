package catalog

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/guards"
	"github.com/iRavenIO/huginn/internal/rules"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/sealer"
)

// Index is one version of the catalogue as a gateway holds it. It does not change once made, so that a call
// that keeps it sees one version from start to end.
type Index struct {
	Catalogue    domain.Catalogue
	ByName       map[string]*domain.DocName
	BySlug       map[string]*domain.DocModel
	ProviderByID map[string]*domain.Provider
	// Ceilings are by subject: kind and id.
	Ceilings map[[2]string][]domain.Ceiling
	// Rules are those that are on, read, in their order.
	Rules []rules.Rule
	// Guards are those that are on, read once for the version, in their order.
	Guards guards.Set
	// Holders are, by the id of a model, the ids of the enabled names whose chain holds it.
	Holders map[string][]string
	secrets map[string]opened
}

type opened struct {
	sealed string
	secret []byte
}

// String never holds a secret, so that an index printed by mistake tells nothing.
func (i *Index) String() string { return "catalogue" }

// GoString is String, for the %#v form.
func (i *Index) GoString() string { return i.String() }

// Secret is the opened secret of a provider.
func (i *Index) Secret(provider string) (string, bool) {
	o, ok := i.secrets[provider]
	return string(o.secret), ok
}

// Follower keeps the newest valid catalogue of the cache in memory.
type Follower struct {
	Cache      cache.Client
	Sealer     Sealer
	Drivers    *driver.Registry
	ModelSlugs func() bool

	loading sync.Mutex
	current atomic.Pointer[Index]
}

// Current is the present index, or nil before the first document was read.
func (f *Follower) Current() *Index { return f.current.Load() }

var errRefused = errors.New("catalog: the document is refused")

// Load reads the document and takes it if it is valid and newer. Otherwise the present one stays.
func (f *Follower) Load(ctx context.Context) error {
	f.loading.Lock()
	defer f.loading.Unlock()
	raw, found, err := f.Cache.Get(ctx, Key)
	if err != nil {
		return err
	}
	if !found {
		return errors.New("catalog: nothing is published")
	}
	doc, err := domain.Decode([]byte(raw))
	if err != nil {
		return err
	}
	was := f.current.Load()
	if was != nil && (doc.Version < was.Catalogue.Version ||
		doc.Version == was.Catalogue.Version && !doc.BuiltAt.After(was.Catalogue.BuiltAt)) {
		return nil
	}
	// A rule this gateway cannot read, or one that names what is gone, never stops the calls.
	checked := doc
	checked.Rules = nil
	// A guard it cannot read refuses the calls it applies to, and no others.
	checked.Guards = nil
	if len(checked.Validate(Known(f.Drivers, f.ModelSlugs != nil && f.ModelSlugs()))) > 0 {
		return errRefused
	}
	i := &Index{Catalogue: doc, ByName: map[string]*domain.DocName{}, BySlug: map[string]*domain.DocModel{},
		ProviderByID: map[string]*domain.Provider{}, Ceilings: map[[2]string][]domain.Ceiling{}, secrets: map[string]opened{}}
	for n := range doc.Names {
		i.ByName[doc.Names[n].Name] = &doc.Names[n]
	}
	for n := range doc.Models {
		i.BySlug[doc.Models[n].Slug] = &doc.Models[n]
	}
	for _, c := range doc.Ceilings {
		at := [2]string{c.SubjectKind, c.SubjectID}
		i.Ceilings[at] = append(i.Ceilings[at], c)
	}
	read, unread := rules.Compile(doc.Rules)
	i.Rules = read
	if len(unread) > 0 && (was == nil || was.Catalogue.Version != doc.Version) {
		logx.Event(ctx, "catalogue.rules_not_read", logx.Count(len(unread)))
	}
	if was != nil && was.Catalogue.Version == doc.Version {
		i.Guards, i.Holders = was.Guards, was.Holders
	} else {
		i.Holders = holders(doc.Names)
		set, lost := guards.Compile(doc.Guards)
		i.Guards = set
		if lost > 0 {
			logx.Event(ctx, "catalogue.guards_not_read", logx.Count(lost))
		}
	}
	for n := range doc.Providers {
		p := &doc.Providers[n]
		i.ProviderByID[p.ID] = p
		if was != nil && was.secrets[p.ID].sealed == p.SecretSealed {
			i.secrets[p.ID] = was.secrets[p.ID]
			continue
		}
		secret, err := f.Sealer.Open(ctx, sealKey, p.SecretSealed, secretPlace(p.ID))
		switch {
		case errors.Is(err, sealer.ErrOpen):
			// This provider cannot be used; the others still can.
			logx.Event(ctx, "catalogue.secret_not_opened")
		case err != nil:
			return errors.New("catalog: the key service does not answer")
		default:
			i.secrets[p.ID] = opened{p.SecretSealed, secret}
		}
	}
	f.current.Store(i)
	return nil
}

func holders(names []domain.DocName) map[string][]string {
	out := map[string][]string{}
	for _, n := range names {
		for _, m := range n.Models {
			if n.Enabled {
				out[m.Model] = append(out[m.Model], n.ID)
			}
		}
	}
	return out
}

// Run follows the catalogue until ctx ends: at the start, on every message and every 60 seconds, which also
// catches up after a message that was missed.
func (f *Follower) Run(ctx context.Context, q *queue.Conn) {
	wake := make(chan struct{}, 1)
	following := false
	for ctx.Err() == nil {
		if !following {
			err := q.Follow(ctx, Changed, func(queue.Message) {
				select {
				case wake <- struct{}{}:
				default:
				}
			})
			following = err == nil
		}
		wait := every
		if err := f.Load(ctx); err != nil && ctx.Err() == nil {
			logx.Event(ctx, "catalogue.not_loaded", logx.ErrorKind("catalogue"))
			if f.Current() == nil {
				wait = time.Second
			}
		}
		select {
		case <-ctx.Done():
		case <-wake:
		case <-time.After(wait):
		}
	}
}
