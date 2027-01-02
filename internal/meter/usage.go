package meter

import (
	"context"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/odin/pkg/httpx"
)

const (
	maxRows  = 10_000
	maxRange = 400 * 24 * time.Hour
	calls    = 200
)

var (
	tagForm   = regexp.MustCompile(`^tag\.[A-Za-z0-9_.-]{1,64}$`)
	grouped   = map[string]bool{"day": true, "hour": true, "user": true, "group": true, "key": true, "name": true, "model": true, "provider": true, "door": true, "status": true}
	filters   = []string{"user", "group", "key", "name", "model", "provider"}
	sumNames  = []string{"calls", "credits", "guard_credits", "saved_credits", "input_token", "cached_input_token", "cache_write_token", "output_token", "reasoning_token", "image", "character", "request"}
	sumSelect = func() string {
		// The record of a model guard's call is not a call, and one of calls refused with nothing held is not one
		// either: those are counted in refused, with the refused calls that had a row of their own.
		out := []string{"toInt64(countIf(door != 'guard' AND stands_for = 0))"}
		// The units of a hit of the answer cache were saved, not used, so they count in no sum.
		used := func(n string) string { return "if(cached = 0, " + n + ", 0)" }
		for i, n := range sumNames[1:] {
			if i >= 3 { // after credits, guard_credits and saved_credits
				n = used(n)
			}
			out = append(out, "toInt64(least(sum(toUInt128("+n+")), 9223372036854775807))")
		}
		return strings.Join(append(out, "sum(toFloat64("+used("audio_second")+"))", "sum(toFloat64("+used("video_second")+"))",
			"toInt64(sumIf(greatest(stands_for, 1), status = 'refused' AND door != 'guard'))"), ", ")
	}()
)

// question is a request for usage, checked. Every value of it reaches the store as a parameter.
type question struct {
	zone     string
	from, to time.Time
	where    []string
	args     []any
	groups   []string
}

// ask reads the query. allowed are the names besides from, to and tz that this route takes.
func (s *Service) ask(q url.Values, allowed map[string]bool, groups map[string]bool, tags bool) (*question, error) {
	for name, v := range q {
		ok := name == "from" || name == "to" || name == "tz" || allowed[name] || tags && tagForm.MatchString(name)
		if !ok || len(v) != 1 || v[0] == "" || len(v[0]) > 256 {
			return nil, httpx.Invalid(name)
		}
	}
	out := &question{zone: "UTC"}
	zone, err := s.Zone()
	if err != nil {
		return nil, err
	}
	out.zone = zone.String()
	if v := q.Get("tz"); v != "" {
		if zone, err = domain.Zone(v); err != nil {
			return nil, httpx.Invalid("tz")
		}
		out.zone = v
	}
	read := func(name string, fallback time.Time, end bool) (time.Time, error) {
		v := q.Get(name)
		if v == "" {
			return fallback, nil
		}
		if t, err := time.Parse(time.RFC3339, v); err == nil {
			return t, nil
		}
		t, err := time.ParseInLocation("2006-01-02", v, zone)
		if err != nil || t.Year() < 2000 || t.Year() > 2200 {
			return t, httpx.Invalid(name)
		}
		if end {
			t = t.AddDate(0, 0, 1) // the last day is part of the range
		}
		return t, nil
	}
	if out.to, err = read("to", s.Clock.Now().Add(time.Second), true); err != nil {
		return nil, err
	}
	if out.from, err = read("from", out.to.Add(-30*24*time.Hour), false); err != nil {
		return nil, err
	}
	if !out.from.Before(out.to) || out.to.Sub(out.from) > maxRange+25*time.Hour {
		return nil, httpx.Invalid("from")
	}
	out.and("tenant = ?", s.Tenant)
	out.and("at >= toDateTime64(?, 3, 'UTC')", utc(out.from))
	out.and("at < toDateTime64(?, 3, 'UTC')", utc(out.to))
	for _, name := range filters {
		if v := q.Get(name); v != "" && allowed[name] {
			if name == "group" {
				out.and("has(groups, ?)", v)
			} else {
				out.and(name+" = ?", v) // name is one of the fixed list
			}
		}
	}
	for name := range q {
		if tags && tagForm.MatchString(name) {
			out.and("tags[?] = ?", strings.TrimPrefix(name, "tag."), q.Get(name))
		}
	}
	if v := q.Get("group_by"); v != "" {
		out.groups = strings.Split(v, ",")
		seen := map[string]bool{}
		for _, g := range out.groups {
			if seen[g] || !(groups[g] || tags && tagForm.MatchString(g)) {
				return nil, httpx.Invalid("group_by")
			}
			seen[g] = true
		}
		if len(out.groups) > 3 {
			return nil, httpx.Invalid("group_by")
		}
	}
	return out, nil
}

func (q *question) and(cond string, args ...any) {
	q.where, q.args = append(q.where, cond), append(q.args, args...)
}

func (q *question) column(g string) (string, []any) {
	switch g {
	case "day":
		return "toString(toDate(at, ?))", []any{q.zone}
	case "hour":
		return "formatDateTime(toStartOfHour(toTimeZone(at, ?)), '%Y-%m-%dT%H:00', ?)", []any{q.zone, q.zone}
	case "group":
		return "arrayJoin(if(empty(groups), [''], groups))", nil
	case "user", "key", "name", "model", "provider", "door", "status":
		return "toString(" + g + ")", nil
	}
	return "tags[?]", []any{strings.TrimPrefix(g, "tag.")}
}

// sums answers the rows of the question, one for each group. Without groups it is one row of totals.
func (s *Service) sums(ctx context.Context, q *question, groups []string) ([]map[string]any, error) {
	db, err := s.Trace(ctx)
	if err != nil {
		return nil, traceDown(err)
	}
	table, err := s.checkedTable()
	if err != nil {
		return nil, err
	}
	var selected, by []string
	var args []any
	for i, g := range groups {
		col, a := q.column(g)
		alias := "g" + strconv.Itoa(i)
		selected, by, args = append(selected, col+" AS "+alias), append(by, alias), append(args, a...)
	}
	text := "SELECT " + strings.Join(append(selected, sumSelect), ", ") + " FROM " + table + " FINAL WHERE " +
		strings.Join(q.where, " AND ")
	if len(by) > 0 {
		list := strings.Join(by, ", ")
		text += " GROUP BY " + list + " ORDER BY " + list + " LIMIT " + strconv.Itoa(maxRows+1)
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	found, err := db.Query(ctx, text+" SETTINGS max_execution_time = 15", append(args, q.args...)...)
	if err != nil {
		return nil, traceDown(err)
	}
	defer func() { _ = found.Close() }()
	out := []map[string]any{}
	for found.Next() {
		keys := make([]string, len(groups))
		counts := make([]int64, len(sumNames))
		var audio, video float64
		var refused int64
		var to []any
		for i := range keys {
			to = append(to, &keys[i])
		}
		for i := range counts {
			to = append(to, &counts[i])
		}
		if err := found.Scan(append(to, &audio, &video, &refused)...); err != nil {
			return nil, traceDown(err)
		}
		row := map[string]any{"audio_second": audio, "video_second": video, "refused": refused}
		for i, g := range groups {
			row[g] = keys[i]
		}
		for i, n := range sumNames {
			row[n] = counts[i]
		}
		out = append(out, row)
	}
	if err := found.Err(); err != nil {
		return nil, traceDown(err)
	}
	if len(out) > maxRows {
		return nil, httpx.Invalid("group_by") // ask a narrower question
	}
	return out, nil
}

// behindSeconds is null when the queue cannot say.
func (s *Service) behindSeconds(ctx context.Context) any {
	age, err := s.Behind(ctx)
	if err != nil {
		return nil
	}
	return int64((age + time.Second - 1) / time.Second)
}

func allowed(names ...string) map[string]bool {
	out := map[string]bool{}
	for _, n := range names {
		out[n] = true
	}
	return out
}

func (s *Service) usage(w http.ResponseWriter, r *http.Request) error {
	q, err := s.ask(r.URL.Query(), allowed(append(filters, "group_by")...), grouped, true)
	if err != nil {
		return err
	}
	rows := []map[string]any{}
	if len(q.groups) > 0 {
		if rows, err = s.sums(r.Context(), q, q.groups); err != nil {
			return err
		}
	}
	totals, err := s.sums(r.Context(), q, nil)
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"rows": rows, "totals": totals[0], "behind_seconds": s.behindSeconds(r.Context())})
}

type cursor struct {
	At   int64  `json:"at"`
	Call string `json:"call"`
}

var callForm = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

func (s *Service) calls(w http.ResponseWriter, r *http.Request) error {
	q, err := s.ask(r.URL.Query(), allowed(append(filters, "cursor", "limit")...), nil, true)
	if err != nil {
		return err
	}
	limit := 50
	if v := r.URL.Query().Get("limit"); v != "" {
		if limit, err = strconv.Atoi(v); err != nil || limit < 1 || limit > calls {
			return httpx.Invalid("limit")
		}
	}
	if v := r.URL.Query().Get("cursor"); v != "" {
		var c cursor
		if httpx.DecodeCursor(v, &c) != nil || !callForm.MatchString(c.Call) || c.At < 0 || c.At > 1<<53 {
			return httpx.Invalid("cursor")
		}
		q.and("(at, call) < (toDateTime64(?, 3, 'UTC'), ?)", utc(time.UnixMilli(c.At)), c.Call)
	}
	db, err := s.Trace(r.Context())
	if err != nil {
		return traceDown(err)
	}
	table, err := s.checkedTable()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	found, err := db.Query(ctx, "SELECT "+columns+" FROM "+table+" FINAL WHERE "+strings.Join(q.where, " AND ")+
		" ORDER BY at DESC, call DESC LIMIT "+strconv.Itoa(limit+1)+" SETTINGS max_execution_time = 15", q.args...)
	if err != nil {
		return traceDown(err)
	}
	defer func() { _ = found.Close() }()
	rows := []map[string]any{}
	var last cursor
	var next *string
	for found.Next() {
		var x row
		if err := found.Scan(&x.Call, &x.at, &x.Tenant, &x.User, &x.Groups, &x.Key, &x.Client, &x.Caller, &x.Name,
			&x.Model, &x.Provider, &x.Route, &x.Door, &x.Rule, &x.Policy, &x.Tries, &x.Cached, &x.Estimated, &x.Status,
			&x.ErrorCode, &x.DurationMs, &x.FirstByteMs, &x.InputToken, &x.CachedInputToken, &x.CacheWriteToken,
			&x.OutputToken, &x.ReasoningToken, &x.Image, &x.AudioSecond, &x.VideoSecond, &x.Character, &x.Request,
			&x.Credits, &x.GuardCredits, &x.SavedCredits, &x.Tags, &x.Job, &x.StandsFor, &x.RefusedBy,
			&x.Run, &x.RunCeiling, &x.Retry); err != nil {
			return traceDown(err)
		}
		if len(rows) == limit {
			c := httpx.EncodeCursor(last)
			next = &c
			break
		}
		last = cursor{x.at.UnixMilli(), x.Call}
		rows = append(rows, x.view())
	}
	if err := found.Err(); err != nil {
		return traceDown(err)
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"rows": rows, "next_cursor": next})
}

func (x *row) view() map[string]any {
	return map[string]any{"call": x.Call, "at": x.at.UTC().Format(time.RFC3339Nano), "user": x.User, "groups": x.Groups,
		"key": x.Key, "client": x.Client, "caller": x.Caller, "name": x.Name, "model": x.Model, "provider": x.Provider,
		"route": x.Route, "door": x.Door, "rule": x.Rule, "policy": x.Policy, "tries": x.Tries, "cached": x.Cached,
		"estimated": x.Estimated, "status": x.Status, "error_code": x.ErrorCode, "duration_ms": x.DurationMs,
		"first_byte_ms": x.FirstByteMs, "input_token": x.InputToken, "cached_input_token": x.CachedInputToken,
		"cache_write_token": x.CacheWriteToken, "output_token": x.OutputToken, "reasoning_token": x.ReasoningToken,
		"image": x.Image, "audio_second": x.AudioSecond, "video_second": x.VideoSecond, "character": x.Character,
		"request": x.Request, "credits": x.Credits, "guard_credits": x.GuardCredits, "saved_credits": x.SavedCredits,
		"tags": x.Tags, "job": x.Job, "stands_for": x.StandsFor, "run_ceiling": x.RunCeiling, "retry": x.Retry}
}
