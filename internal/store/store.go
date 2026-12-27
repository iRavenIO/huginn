// Package store reads and writes the tables of the catalogue.
package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/odin/pkg/rq"
)

// Change is one row to write, or to delete when Row is nil.
type Change struct {
	Table, ID string
	Row       any
}

// Meta is what every written row carries besides its own columns.
type Meta struct {
	At int64
	By string
}

// Store is what the catalog service needs from the tables.
type Store interface {
	// Load reads every row, and the version they are of.
	Load(ctx context.Context) (domain.Rows, error)
	// Commit writes the changes and raises the version, all or nothing, and only if the version is still base.
	// It tells whether it did.
	Commit(ctx context.Context, base int64, m Meta, changes []Change) (bool, error)
}

// The tables of the catalogue.
const (
	Provider = "huginn_provider"
	Model    = "huginn_model"
	Route    = "huginn_route"
	Price    = "huginn_price"
	Name     = "huginn_name"
	Ceiling  = "huginn_ceiling"
	Limit    = "huginn_limit"
	Rule     = "huginn_rule"
	Guard    = "huginn_guard"
)

type table struct {
	// columns besides id; "json" ones hold JSON text, "bool" ones 0 or 1.
	columns, json, bool []string
	versioned           bool
}

var tables = map[string]table{
	Guard: {columns: []string{"position", "title", "kind", "stage", "action", "config", "stream_mode", "names",
		"on_error", "enabled"}, json: []string{"config", "names"}, bool: []string{"enabled"}, versioned: true},
	Rule: {columns: []string{"position", "title", "when", "then", "enabled"}, json: []string{"when", "then"},
		bool: []string{"enabled"}, versioned: true},
	Ceiling: {columns: []string{"subject_kind", "subject_id", "window", "limit_credits", "warn_percent",
		"enabled", "raised_credits", "raised_until"}, bool: []string{"enabled"}, versioned: true},
	Limit: {columns: []string{"subject_kind", "subject_id", "rpm", "tpm", "concurrent"}, versioned: true},
	Provider: {columns: []string{"driver", "name", "base_url", "secret_sealed", "options", "rpm", "tpm", "budget_credits",
		"budget_window", "enabled"}, json: []string{"options"}, bool: []string{"enabled"}, versioned: true},
	Model: {columns: []string{"slug", "doors", "context_tokens", "output_tokens", "policy", "retries", "weights_version",
		"enabled"}, json: []string{"doors"}, bool: []string{"enabled"}, versioned: true},
	Route: {columns: []string{"model_id", "provider_id", "upstream_model", "priority", "weight", "enabled"},
		bool: []string{"enabled"}, versioned: true},
	Price: {columns: []string{"provider_id", "upstream_model", "unit", "credits", "per", "tier_from", "valid_from"}},
	Name: {columns: []string{"name", "policy", "visible_to", "cache_enabled", "cache_ttl_seconds", "cache_scope",
		"weights_version", "enabled"}, json: []string{"visible_to"}, bool: []string{"cache_enabled", "enabled"}, versioned: true},
}

const (
	current = `(SELECT version FROM huginn_catalogue_version WHERE id = 1) = ?`
	bump    = `UPDATE huginn_catalogue_version SET version = version + 1, updated_at = ?, updated_by = ? WHERE id = 1 AND version = ?`
)

// Statements are the statements of a commit. Each does nothing when the version is no longer base, and the
// last raises it. Only names of this file reach the text; every value is a parameter.
func Statements(tenant string, base int64, m Meta, changes []Change) ([]rq.Stmt, error) {
	var out []rq.Stmt
	for _, c := range changes {
		t, ok := tables[c.Table]
		if !ok {
			return nil, errors.New("store: no such table")
		}
		if c.Table == Name {
			out = append(out, rq.Stmt{SQL: "DELETE FROM huginn_name_model WHERE name_id = ? AND " + current, Args: []any{c.ID, base}})
		}
		if c.Row == nil {
			out = append(out, rq.Stmt{SQL: "DELETE FROM " + c.Table + " WHERE id = ? AND " + current, Args: []any{c.ID, base}})
			continue
		}
		b, err := json.Marshal(c.Row)
		if err != nil {
			return nil, err
		}
		var row map[string]any
		d := json.NewDecoder(bytes.NewReader(b))
		d.UseNumber()
		if err := d.Decode(&row); err != nil {
			return nil, err
		}
		columns, args := []string{"id"}, []any{c.ID}
		all := t.columns
		if t.versioned {
			all = append(slices.Clone(all), "version")
		}
		for _, col := range all {
			v, err := value(t, col, row[col])
			if err != nil {
				return nil, err
			}
			columns, args = append(columns, col), append(args, v)
		}
		columns = append(columns, "tenant_id", "created_at", "updated_at", "updated_by")
		args = append(args, tenant, m.At, m.At, m.By, base)
		var set []string
		for _, col := range columns {
			if col != "id" && col != "created_at" && col != "tenant_id" {
				set = append(set, fmt.Sprintf("%q = excluded.%q", col, col))
			}
		}
		out = append(out, rq.Stmt{SQL: "INSERT INTO " + c.Table + " (" + quoted(columns) + ") SELECT " +
			marks(len(columns)) + " WHERE " + current + " ON CONFLICT(id) DO UPDATE SET " + strings.Join(set, ", "), Args: args})
		if n, isName := c.Row.(domain.Name); isName {
			for _, x := range n.Models {
				out = append(out, rq.Stmt{SQL: "INSERT INTO huginn_name_model (name_id, model_id, priority, weight, tenant_id, " +
					"created_at, updated_at, updated_by) SELECT ?, ?, ?, ?, ?, ?, ?, ? WHERE " + current,
					Args: []any{c.ID, x.Model, x.Priority, x.Weight, tenant, m.At, m.At, m.By, base}})
			}
		}
	}
	return append(out, rq.Stmt{SQL: bump, Args: []any{m.At, m.By, base}}), nil
}

func value(t table, col string, v any) (any, error) {
	switch {
	// A false that is left out of the JSON is still a 0.
	case v == nil && !slices.Contains(t.bool, col):
		return nil, nil
	case slices.Contains(t.json, col):
		b, err := json.Marshal(v)
		return string(b), err
	case slices.Contains(t.bool, col):
		if v == true {
			return 1, nil
		}
		return 0, nil
	}
	if n, ok := v.(json.Number); ok {
		return n.Int64()
	}
	return v, nil
}

func quoted(columns []string) string {
	q := make([]string, len(columns))
	for i, c := range columns {
		q[i] = `"` + c + `"`
	}
	return strings.Join(q, ", ")
}

func marks(n int) string { return strings.TrimSuffix(strings.Repeat("?, ", n), ", ") }

// SQL is the store in rqlite.
type SQL struct {
	DB     *rq.DB
	Tenant string
}

// Commit implements Store.
func (s SQL) Commit(ctx context.Context, base int64, m Meta, changes []Change) (bool, error) {
	stmts, err := Statements(s.Tenant, base, m, changes)
	if err != nil {
		return false, err
	}
	res, err := s.DB.Exec(ctx, stmts...)
	if err != nil {
		return false, err
	}
	return res[len(res)-1].RowsAffected == 1, nil
}

func object(name string, t table) string {
	parts := []string{`'id', id`}
	all := t.columns
	if t.versioned {
		all = append(slices.Clone(all), "version")
	}
	for _, c := range all {
		v := `"` + c + `"`
		if slices.Contains(t.json, c) {
			v = "json(" + v + ")"
		} else if slices.Contains(t.bool, c) {
			v = "json(CASE " + v + " WHEN 0 THEN 'false' ELSE 'true' END)"
		}
		parts = append(parts, "'"+c+"', "+v)
	}
	return "SELECT json_object(" + strings.Join(parts, ", ") + ") FROM " + name + " ORDER BY id"
}

func read[T any](ctx context.Context, db *rq.DB, sql string, to *[]T) error {
	rows, err := db.Query(ctx, rq.Weak, rq.Stmt{SQL: sql})
	if err != nil {
		return err
	}
	*to = make([]T, 0, rows.Len())
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return err
		}
		var v T
		if err := json.Unmarshal([]byte(s), &v); err != nil {
			return errors.New("store: a row cannot be read")
		}
		*to = append(*to, v)
	}
	return nil
}

const loadTries = 20

// Load implements Store. It reads again when a write came in between, so that the rows are of one version.
func (s SQL) Load(ctx context.Context) (domain.Rows, error) {
	version := func() (v int64, err error) {
		err = s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT version FROM huginn_catalogue_version WHERE id = 1"}, &v)
		return v, err
	}
	for range loadTries {
		var r domain.Rows
		var err error
		if r.Version, err = version(); err != nil {
			return r, err
		}
		type member struct {
			Name string `json:"name_id"`
			domain.NameModel
		}
		var members []member
		err = errors.Join(
			read(ctx, s.DB, object(Provider, tables[Provider]), &r.Providers),
			read(ctx, s.DB, object(Model, tables[Model]), &r.Models),
			read(ctx, s.DB, object(Route, tables[Route]), &r.Routes),
			read(ctx, s.DB, object(Price, tables[Price]), &r.Prices),
			read(ctx, s.DB, object(Name, tables[Name]), &r.Names),
			read(ctx, s.DB, "SELECT json_object('name_id', name_id, 'model', model_id, 'priority', priority, 'weight', weight) "+
				"FROM huginn_name_model ORDER BY name_id, priority, model_id", &members),
			read(ctx, s.DB, object(Rule, tables[Rule]), &r.Rules),
			read(ctx, s.DB, object(Guard, tables[Guard]), &r.Guards),
			read(ctx, s.DB, object(Ceiling, tables[Ceiling]), &r.Ceilings),
			read(ctx, s.DB, object(Limit, tables[Limit]), &r.Limits))
		if err != nil {
			return r, err
		}
		for i := range r.Names {
			for _, x := range members {
				if x.Name == r.Names[i].ID {
					r.Names[i].Models = append(r.Names[i].Models, x.NameModel)
				}
			}
		}
		after, err := version()
		if err != nil || after == r.Version {
			return r, err
		}
	}
	return domain.Rows{}, errors.New("store: the catalogue changes too fast to be read")
}
