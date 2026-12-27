// Package jobs is the service `jobs`: the files a caller gives a model or receives from one. A file's bytes go between the caller and the object store; this service only
// signs addresses, checks what arrived and removes what has passed its time.
package jobs

import (
	"context"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"

	_ "github.com/iRavenIO/huginn/internal/domain" // the codes
	"github.com/iRavenIO/huginn/internal/gateway"
)

const (
	readScope  = "huginn.jobs.read"
	writeScope = "huginn.jobs.write"
	uploadLife = 15 * time.Minute
	linkLife   = 5 * time.Minute
	// openLife is how long a file that is not completed stays.
	openLife = 24 * time.Hour
	maxBody  = 1 << 12
)

var (
	// writing is who may make, complete and delete files of its own: a signed-in user, or a key with the scope.
	// Another application that signed a user in reaches the gateway and usage/me only.
	writing = authz.Rule{Permission: writeScope, AllowUser: true}

	mediaType = regexp.MustCompile(`^[a-z0-9][a-z0-9!#$&^_.+-]{0,126}/[a-z0-9][a-z0-9!#$&^_.+-]{0,126}$`)
	purpose   = regexp.MustCompile(`^[a-z0-9_.-]{1,64}$`)
)

// Service holds what the files need.
type Service struct {
	DB    *rq.DB
	Cache cache.Client
	Clock clock.Clock
	// Objects opens the object store that the settings name now.
	Objects func(context.Context) (Objects, error)
	Tenant  string
	// The settings huginn.files.*.
	KeepDays, MaxMB, MaxOpen, MaxTotalMB func() int64
	// Gateway is the path of a call, which a job takes to its provider.
	Gateway *gateway.Gateway
	// The settings huginn.jobs.*.
	JobDays, MaxResultMB func() int64
}

// owner is whose a file is: the user a credential names, else its key. One of the two is set.
type owner struct{ user, key string }

func (o owner) id() string {
	if o.user != "" {
		return o.user
	}
	return o.key
}

func ownerOf(c credential.Caller) (owner, error) {
	switch {
	case ids.Valid(c.User, "usr"):
		return owner{user: c.User}, nil
	case ids.Valid(c.Key, "key"):
		return owner{key: c.Key}, nil
	}
	return owner{}, errs.New("forbidden")
}

// readsAll tells whether the caller holds huginn.jobs.read over everybody's files. A request that names a user
// acts for that user only.
func readsAll(c credential.Caller) bool {
	switch c.Kind {
	case credential.User:
		return !c.App && authz.RoleHolds(c.Role, readScope)
	case credential.Key:
		return c.User == "" && slices.Contains(c.Scopes, readScope)
	}
	return false
}

// file is a row of huginn_file.
type file struct {
	id, purpose, mediaType, state, object string
	owner                                 owner
	bytes, expires, created               int64
}

func (f file) uploadKey() string { return "uploads/" + f.owner.id() + "/" + f.id }
func (f file) filesPrefix() string {
	return "files/" + f.owner.id() + "/" + f.id + "/"
}

func when(ms int64) string { return time.UnixMilli(ms).UTC().Format(time.RFC3339) }

func (f file) answer() map[string]any {
	out := map[string]any{"id": f.id, "purpose": f.purpose, "media_type": f.mediaType, "bytes": f.bytes,
		"state": f.state, "created_at": when(f.created), "expires_at": when(f.expires)}
	if f.owner.user != "" {
		out["user"] = f.owner.user
	} else {
		out["key"] = f.owner.key
	}
	return out
}

// Register adds the routes. Who may read is decided in the handler: the owner who may write, or for the facts
// one who reads all, and no one rule of a route says that.
func (s *Service) Register(rt *authz.Router) {
	const base = "/huginn/v1/files"
	within := authz.Rule{AllowAnonymous: true}
	rt.Handle("POST "+base, s.create, writing)
	rt.Handle("POST "+base+"/{id}/complete", s.complete, writing)
	rt.Handle("GET "+base+"/{id}", s.get, within)
	rt.Handle("GET "+base+"/{id}/content", s.content, within)
	rt.Handle("DELETE "+base+"/{id}", s.delete, writing)
	s.registerJobs(rt)
}

// find gives a file that has not passed its time.
func (s *Service) find(ctx context.Context, id string) (file, bool, error) {
	if !ids.Valid(id, "fil") {
		return file{}, false, nil
	}
	list, err := s.query(ctx, "id = ? AND expires_at > ?", id, s.Clock.Now().UnixMilli())
	if err != nil || len(list) == 0 {
		return file{}, false, err
	}
	return list[0], true, nil
}

func (s *Service) query(ctx context.Context, where string, args ...any) ([]file, error) {
	found, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id, owner_user, owner_key, purpose, media_type, bytes, " +
		"state, object, expires_at, created_at FROM huginn_file WHERE tenant_id = ? AND " + where,
		Args: append([]any{s.Tenant}, args...)})
	if err != nil {
		return nil, err
	}
	var out []file
	for found.Next() {
		var f file
		if err := found.Scan(&f.id, &f.owner.user, &f.owner.key, &f.purpose, &f.mediaType, &f.bytes, &f.state,
			&f.object, &f.expires, &f.created); err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, nil
}

func (s *Service) exec(ctx context.Context, sql string, args ...any) (int64, error) {
	done, err := s.DB.Exec(ctx, rq.Stmt{SQL: sql, Args: args})
	if err != nil {
		return 0, err
	}
	return done[0].RowsAffected, nil
}

// own gives the caller's own file. Everything else is not found: what is another's is not told apart from what
// is not there.
func (s *Service) own(r *http.Request) (file, error) {
	me, err := ownerOf(credential.From(r.Context()))
	if err != nil {
		return file{}, err
	}
	f, found, err := s.find(r.Context(), r.PathValue("id"))
	if err != nil || !found || f.owner != me {
		return file{}, or(err, errs.New("file_not_found"))
	}
	return f, nil
}

// readable gives a file that the caller may read: its content to the owner only; its facts also to one who
// holds huginn.jobs.read.
func (s *Service) readable(r *http.Request, content bool) (file, error) {
	c := credential.From(r.Context())
	writes, all := writing.Decide(c), readsAll(c)
	if writes != nil && !all {
		return file{}, writes
	}
	f, found, err := s.find(r.Context(), r.PathValue("id"))
	if err != nil || !found {
		return file{}, or(err, errs.New("file_not_found"))
	}
	if me, err := ownerOf(c); (content || !all) && (err != nil || f.owner != me) {
		return file{}, errs.New("file_not_found")
	}
	return f, nil
}

func or(a, b error) error {
	if a != nil {
		return a
	}
	return b
}

func (s *Service) create(w http.ResponseWriter, r *http.Request) error {
	me, err := ownerOf(credential.From(r.Context()))
	if err != nil {
		return err
	}
	var body struct {
		Purpose   string `json:"purpose"`
		MediaType string `json:"media_type"`
		Bytes     int64  `json:"bytes"`
	}
	if err := httpx.Decode(r, &body, maxBody); err != nil {
		return err
	}
	kind := strings.ToLower(body.MediaType)
	switch {
	case !purpose.MatchString(body.Purpose):
		return httpx.Invalid("purpose")
	case !mediaType.MatchString(kind):
		return httpx.Invalid("media_type")
	case body.Bytes < 1:
		return httpx.Invalid("bytes")
	case body.Bytes > s.MaxMB()<<20:
		return errs.New("file_too_large", map[string]any{"max_mb": s.MaxMB()})
	}
	ctx := r.Context()
	store, err := s.Objects(ctx)
	if err != nil {
		return err
	}
	now := s.Clock.Now()
	f := file{id: ids.New("fil"), owner: me, purpose: body.Purpose, mediaType: kind, bytes: body.Bytes, state: "pending",
		created: now.UnixMilli(), expires: now.Add(openLife).UnixMilli()}
	if err := s.insert(ctx, f); err != nil {
		return err
	}
	if err := s.keptOfGone(ctx, f); err != nil {
		return err
	}
	address, headers, err := store.Upload(ctx, f.uploadKey(), f.mediaType, f.bytes, uploadLife)
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusCreated, map[string]any{"file": f.answer(), "upload": map[string]any{
		"url": address, "method": http.MethodPut, "headers": headers, "expires_at": when(now.Add(uploadLife).UnixMilli())}})
}

// held is what an owner holds and has open: one condition for both counts of insert.
const held = " FROM huginn_file WHERE tenant_id = ? AND owner_user = ? AND owner_key = ? AND expires_at > ?"

// insert writes the row, unless the owner has as many files open, or as many bytes, as may be: one statement
// counts and writes.
func (s *Service) insert(ctx context.Context, f file) error {
	mine := []any{s.Tenant, f.owner.user, f.owner.key, f.created}
	args := []any{f.id, f.owner.user, f.owner.key, f.purpose, f.mediaType, f.bytes, f.expires, s.Tenant, f.created,
		f.created, f.owner.id()}
	args = append(append(append(args, mine...), s.MaxOpen()), mine...)
	written, err := s.exec(ctx, "INSERT INTO huginn_file (id, owner_user, owner_key, purpose, media_type, bytes, state, "+
		"expires_at, tenant_id, created_at, updated_at, updated_by) SELECT ?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?, ?, ? "+
		"WHERE (SELECT count(*)"+held+" AND state = 'pending') < ? "+
		"AND (SELECT coalesce(sum(bytes), 0)"+held+") + ? <= ?", append(args, f.bytes, s.MaxTotalMB()<<20)...)
	if err != nil || written == 1 {
		return err
	}
	var open int64
	if err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT count(*)" + held + " AND state = 'pending'", Args: mine},
		&open); err != nil {
		return err
	}
	if open >= s.MaxOpen() {
		return errs.New("rate_limited", map[string]any{"limit": "open_uploads", "retry_after": 60})
	}
	return errs.New("space_full", map[string]any{"max_total_mb": s.MaxTotalMB()})
}

func (s *Service) get(w http.ResponseWriter, r *http.Request) error {
	f, err := s.readable(r, false)
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, f.answer())
}

func (s *Service) content(w http.ResponseWriter, r *http.Request) error {
	f, err := s.readable(r, true)
	if err != nil {
		return err
	}
	if f.state != "ready" {
		return httpx.Invalid("state")
	}
	store, err := s.Objects(r.Context())
	if err != nil {
		return err
	}
	address, err := store.Download(r.Context(), f.object, f.mediaType, linkLife)
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"url": address,
		"expires_at": when(s.Clock.Now().Add(linkLife).UnixMilli())})
}

// complete takes what was uploaded as the file. It copies it to a path that no upload address leads to, so what
// is checked here is what stays. It may be repeated.
func (s *Service) complete(w http.ResponseWriter, r *http.Request) error {
	f, err := s.own(r)
	if err != nil {
		return err
	}
	if f.state == "ready" {
		return httpx.JSON(w, http.StatusOK, f.answer())
	}
	ctx := r.Context()
	store, err := s.Objects(ctx)
	if err != nil {
		return err
	}
	size, mark, found, err := store.Stat(ctx, f.uploadKey())
	switch {
	case err != nil:
		return err
	case !found:
		return s.completed(w, r, httpx.Invalid("upload"))
	case size != f.bytes:
		return httpx.Invalid("bytes")
	}
	object := f.filesPrefix() + ids.New("obj")
	copied, err := store.Copy(ctx, f.uploadKey(), object, mark, f.mediaType)
	if err != nil {
		return err
	}
	if !copied {
		return s.completed(w, r, httpx.Invalid("upload"))
	}
	now := s.Clock.Now()
	expires := now.Add(time.Duration(s.KeepDays()) * 24 * time.Hour).UnixMilli()
	won, err := s.exec(ctx, "UPDATE huginn_file SET state = 'ready', object = ?, expires_at = ?, updated_at = ?, "+
		"updated_by = ? WHERE id = ? AND tenant_id = ? AND state = 'pending' AND expires_at > ?",
		object, expires, now.UnixMilli(), f.owner.id(), f.id, s.Tenant, now.UnixMilli())
	if err != nil {
		return err // whether the row names the copy is not known: the sweep decides
	}
	if won == 0 {
		if err := store.Delete(ctx, object); err != nil {
			return err
		}
		return s.completed(w, r, errs.New("file_not_found"))
	}
	if err := s.keptOfGone(ctx, f); err != nil {
		return err
	}
	// What is left of the upload is named by no row: the sweep takes it if this does not.
	_ = store.Delete(ctx, f.uploadKey())
	f.state, f.expires = "ready", expires
	return httpx.JSON(w, http.StatusOK, f.answer())
}

// completed answers a completion that found nothing to take: another may have completed the file meanwhile.
func (s *Service) completed(w http.ResponseWriter, r *http.Request, otherwise error) error {
	f, err := s.own(r)
	if err != nil {
		return err
	}
	if f.state != "ready" {
		return otherwise
	}
	return httpx.JSON(w, http.StatusOK, f.answer())
}

func (s *Service) delete(w http.ResponseWriter, r *http.Request) error {
	f, err := s.own(r)
	if err != nil {
		return err
	}
	if err := s.remove(r.Context(), f); err != nil {
		return err
	}
	return httpx.NoContent(w)
}
