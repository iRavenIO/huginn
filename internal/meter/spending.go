package meter

import (
	"context"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/ch"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/logx"
)

// largest is how many of each kind are listed; the rest is one sum.
const largest = 10

type share struct {
	ID      string `json:"id"`
	Credits int64  `json:"credits"`
}

type shares struct {
	Top   []share `json:"top"`
	Other int64   `json:"other_credits"`
}

// filled is who filled a ceiling in its present window, from the records of usage.
type filled struct {
	Credits int64   `json:"credits"`
	Refused int64   `json:"refused"`
	ByUser  *shares `json:"by_user,omitempty"`
	ByKey   *shares `json:"by_key,omitempty"`
	ByName  *shares `json:"by_name"`
}

// spending answers who filled one ceiling: the ceiling itself, and, for a caller who may read usage and while
// the trace store answers, the sums. The subject of a default is named by subject_id.
func (s *Service) spending(w http.ResponseWriter, r *http.Request) error {
	q := r.URL.Query()
	for name, v := range q {
		if name != "subject_id" || len(v) != 1 {
			return httpx.Invalid(name)
		}
	}
	rows, err := s.load(r)
	if err != nil {
		return err
	}
	c, err := find(rows.Ceilings, r.PathValue("id"), ceilingID)
	if err != nil {
		return err
	}
	kind, subject := c.SubjectKind, c.SubjectID
	switch kind {
	case "installation":
		subject = "-"
	case "user_default":
		kind, subject = "user", q.Get("subject_id")
	case "key_default":
		kind, subject = "key", q.Get("subject_id")
	}
	isDefault := kind != c.SubjectKind
	if isDefault != q.Has("subject_id") || subject != "-" && !callForm.MatchString(subject) {
		return httpx.Invalid("subject_id")
	}
	zone, err := s.Zone()
	if err != nil {
		return err
	}
	window, err := domain.WindowAt(c.Window, s.Clock.Now(), zone)
	if err != nil {
		return err
	}
	out := map[string]any{"ceiling": s.showCeiling(c), "starts_at": window.Start.UTC(), "resets_at": window.End.UTC(), "spending": nil}
	if (authz.Rule{Permission: usageRead}).Decide(credential.From(r.Context())) != nil {
		out["unavailable"] = "permission"
	} else if found, err := s.filledBy(r.Context(), kind, subject, c.Window, window.Start, window.End); err != nil {
		logx.Event(r.Context(), "meter.spending_not_read", logx.ErrorKind("trace_store"))
		out["unavailable"] = "trace_store"
	} else {
		out["spending"] = found
	}
	return httpx.JSON(w, http.StatusOK, out)
}

// filledBy reads the sums of one subject's records between from and to. Only names of this file reach the text
// of a statement.
func (s *Service) filledBy(ctx context.Context, kind, subject, window string, from, to time.Time) (*filled, error) {
	db, err := s.Trace(ctx)
	if err != nil {
		return nil, err
	}
	table, err := s.checkedTable()
	if err != nil {
		return nil, err
	}
	where := []string{"tenant = ?", "at >= toDateTime64(?, 3, 'UTC')", "at < toDateTime64(?, 3, 'UTC')"}
	args := []any{s.Tenant, utc(from), utc(to)}
	scope, scoped := slices.Clone(where), slices.Clone(args)
	switch kind {
	case "group":
		scope, scoped = append(scope, "has(groups, ?)"), append(scoped, subject)
	case "user", "key":
		scope, scoped = append(scope, kind+" = ?"), append(scoped, subject)
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	out := &filled{}
	in := " FROM " + table + " FINAL WHERE "
	if err := one(ctx, db, "SELECT toInt64(sum(credits + guard_credits))"+in+strings.Join(scope, " AND "), scoped, &out.Credits); err != nil {
		return nil, err
	}
	refused := append(slices.Clone(where), "status = 'refused'", "refused_by = ?")
	if err := one(ctx, db, "SELECT toInt64(sum(greatest(stands_for, 1)))"+in+strings.Join(refused, " AND "),
		append(slices.Clone(args), kind+":"+subject+":"+window), &out.Refused); err != nil {
		return nil, err
	}
	// A key's spending is of one person and one key, a person's of one person.
	wanted := map[string]**shares{"name": &out.ByName}
	if kind != "key" {
		wanted["key"] = &out.ByKey
	}
	if kind == "installation" || kind == "group" {
		wanted["user"] = &out.ByUser
	}
	for column, into := range wanted {
		text := "SELECT " + column + ", toInt64(sum(credits + guard_credits)) AS c" + in + strings.Join(scope, " AND ") +
			" GROUP BY " + column + " ORDER BY c DESC, " + column + " LIMIT " + strconv.Itoa(largest) + " SETTINGS max_execution_time = 15"
		found, err := db.Query(ctx, text, scoped...)
		if err != nil {
			return nil, err
		}
		list := &shares{Top: []share{}, Other: out.Credits}
		for found.Next() {
			var x share
			if err := found.Scan(&x.ID, &x.Credits); err != nil {
				_ = found.Close()
				return nil, err
			}
			list.Top, list.Other = append(list.Top, x), list.Other-x.Credits
		}
		_ = found.Close()
		if err := found.Err(); err != nil {
			return nil, err
		}
		// Records may arrive between the two reads.
		list.Other = max(list.Other, 0)
		*into = list
	}
	return out, nil
}

// one reads the single number of a statement.
func one(ctx context.Context, db *ch.Conn, text string, args []any, to *int64) error {
	found, err := db.Query(ctx, text+" SETTINGS max_execution_time = 15", args...)
	if err != nil {
		return err
	}
	defer func() { _ = found.Close() }()
	if found.Next() {
		if err := found.Scan(to); err != nil {
			return err
		}
	}
	return found.Err()
}
