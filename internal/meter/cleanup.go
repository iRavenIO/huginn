package meter

import (
	"context"
	"encoding/json"
	"slices"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/store"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/queue"
)

// Deleted removes the ceilings and limits of a deleted user, key or group, and takes a group out of every
// name's visible_to. A name left with no group is seen by nobody, not by all. It is safe to repeat. Usage
// rows keep the id. Files and jobs are the work of the service `jobs`.
func (s *Service) Deleted(ctx context.Context, m queue.Message) error {
	var data struct{ User, Key, Group string }
	if err := json.Unmarshal(m.Data, &data); err != nil {
		return err
	}
	var kind, id string
	switch m.Type {
	case "heimdall.user.deleted":
		kind, id = "user", data.User
	case "heimdall.key.revoked":
		kind, id = "key", data.Key
	case "heimdall.group.deleted":
		kind, id = "group", data.Group
	}
	if id == "" {
		return nil
	}
	// The one content Huginn keeps goes first; an error brings the event again.
	if kind == "user" && s.Answers != nil {
		if err := s.Answers.DeleteUser(ctx, id); err != nil {
			return err
		}
	}
	ctx = credential.With(ctx, credential.Caller{Kind: credential.User, User: "huginn-meter", Tenant: s.Tenant})
	return s.Catalog.Write(ctx, "subject", id, func(rows domain.Rows) (out []store.Change, _ error) {
		for _, c := range rows.Ceilings {
			if c.SubjectKind == kind && c.SubjectID == id {
				out = append(out, store.Change{Table: store.Ceiling, ID: c.ID})
			}
		}
		for _, l := range rows.Limits {
			if l.SubjectKind == kind && l.SubjectID == id {
				out = append(out, store.Change{Table: store.Limit, ID: l.ID})
			}
		}
		for _, n := range rows.Names {
			var groups []string
			if kind != "group" || json.Unmarshal(n.VisibleTo, &groups) != nil || !slices.Contains(groups, id) {
				continue
			}
			left, err := json.Marshal(slices.DeleteFunc(groups, func(g string) bool { return g == id }))
			if err != nil {
				return nil, err
			}
			n.VisibleTo, n.Version = left, n.Version+1
			out = append(out, store.Change{Table: store.Name, ID: n.ID, Row: n})
		}
		return out, nil
	})
}
