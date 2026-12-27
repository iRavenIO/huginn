package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/queue"
)

const (
	sweepEvery = 10 * time.Minute
	// young is the age below which an object that no row names is left: its row may be about to name it.
	young = time.Hour
	// goneLife is how long the mark of a deleted owner stays: longer than any request lasts.
	goneLife = 7 * 24 * time.Hour
)

func goneKey(owner string) string { return "huginn:files:gone:" + owner }

// keptOfGone removes a file that was written while its owner was being deleted. The mark is set before the
// owner's files are listed, so either that list holds the file or this sees the mark.
func (s *Service) keptOfGone(ctx context.Context, f file) error {
	_, gone, err := s.Cache.Get(ctx, goneKey(f.owner.id()))
	if err != nil || !gone {
		return err
	}
	if err := s.remove(ctx, f); err != nil {
		return err
	}
	return errs.New("file_not_found")
}

// remove takes a file away: first it passes its time, so that no request reads of it again, then the objects go,
// then the row. A failure leaves the row for the sweep.
func (s *Service) remove(ctx context.Context, f file) error {
	if _, err := s.exec(ctx, "UPDATE huginn_file SET expires_at = 0 WHERE id = ? AND tenant_id = ?", f.id, s.Tenant); err != nil {
		return err
	}
	store, err := s.Objects(ctx)
	if err != nil {
		return err
	}
	if err := store.Delete(ctx, f.uploadKey()); err != nil {
		return err
	}
	list, err := store.List(ctx, f.filesPrefix(), "")
	if err != nil {
		return err
	}
	for _, o := range list {
		if err := store.Delete(ctx, o.Key); err != nil {
			return err
		}
	}
	_, err = s.exec(ctx, "DELETE FROM huginn_file WHERE id = ? AND tenant_id = ?", f.id, s.Tenant)
	return err
}

// Deleted removes the files of a deleted user or a revoked key. It is safe to repeat.
func (s *Service) Deleted(ctx context.Context, m queue.Message) error {
	var data struct{ User, Key string }
	if err := json.Unmarshal(m.Data, &data); err != nil {
		return err
	}
	column, id := "owner_user", data.User
	if m.Type == "heimdall.key.revoked" {
		column, id = "owner_key", data.Key
	}
	if id == "" {
		return nil
	}
	if err := s.Cache.Set(ctx, goneKey(id), "1", goneLife); err != nil {
		return err
	}
	if err := s.cancelAll(ctx, column, id); err != nil {
		return err
	}
	list, err := s.query(ctx, column+" = ?", id)
	if err != nil {
		return err
	}
	for _, f := range list {
		if err := s.remove(ctx, f); err != nil {
			return err
		}
	}
	return nil
}

// Sweep removes what has passed its time, and once a day the objects that no row names. Every copy may run it.
func (s *Service) Sweep(ctx context.Context) error {
	due, err := s.query(ctx, "expires_at <= ? LIMIT 500", s.Clock.Now().UnixMilli())
	if err != nil {
		return err
	}
	for _, f := range due {
		err = errors.Join(err, s.remove(ctx, f))
	}
	return errors.Join(err, s.forgetJobs(ctx), s.daily(ctx))
}

// daily looks for orphans if no copy has done so today: the mark in the cache says so.
func (s *Service) daily(ctx context.Context) error {
	mark := "huginn:files:orphans:" + s.Tenant
	mine, err := s.Cache.SetNX(ctx, mark, "1", 24*time.Hour)
	if err != nil || !mine {
		return err
	}
	if err := errors.Join(s.orphans(ctx, "uploads/"), s.orphans(ctx, "files/")); err != nil {
		return errors.Join(err, s.Cache.Del(ctx, mark)) // the next run tries again
	}
	return nil
}

func (s *Service) orphans(ctx context.Context, prefix string) error {
	store, err := s.Objects(ctx)
	if err != nil {
		return err
	}
	for after := ""; ; {
		list, err := store.List(ctx, prefix, after)
		if err != nil || len(list) == 0 {
			return err
		}
		after = list[len(list)-1].Key
		named, err := s.named(ctx, list)
		if err != nil {
			return err
		}
		for _, o := range list {
			if named[o.Key] || s.Clock.Now().Sub(o.Modified) < young {
				continue
			}
			if err := store.Delete(ctx, o.Key); err != nil {
				return err
			}
		}
	}
}

// named are the objects of one page of a listing that a row still needs, asked in one question: an upload while
// its file is open, a file's object once the row names it.
func (s *Service) named(ctx context.Context, list []blob.Object) (map[string]bool, error) {
	var found []any
	for _, o := range list {
		if part := strings.Split(o.Key, "/"); len(part) >= 3 && ids.Valid(part[2], "fil") {
			found = append(found, part[2])
		}
	}
	out := map[string]bool{}
	if len(found) == 0 {
		return out, nil
	}
	rows, err := s.query(ctx, "id IN (?"+strings.Repeat(", ?", len(found)-1)+")", found...)
	if err != nil {
		return nil, err
	}
	for _, f := range rows {
		if f.state == "pending" {
			out[f.uploadKey()] = true
		}
		if f.object != "" {
			out[f.object] = true
		}
	}
	return out, nil
}
