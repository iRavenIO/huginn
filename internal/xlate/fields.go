// Package xlate translates between the doors and the drivers. A request
// is read member by member, by the exact names; what is not read is refused, never dropped.
package xlate

import (
	"encoding/json"
	"slices"
	"strings"

	"github.com/iRavenIO/huginn/internal/driver"
)

// fields are the members of one object that are not yet read. A member of null counts as absent.
type fields map[string]json.RawMessage

// object reads a value that must be an object. what names the field in a refusal.
func object(raw []byte, what string) (fields, error) {
	var f fields
	if json.Unmarshal(raw, &f) != nil || f == nil {
		return nil, driver.Invalid(what)
	}
	for name, v := range f {
		if string(v) == "null" {
			delete(f, name)
		}
	}
	return f, nil
}

// take reads a member into v and marks it read. An absent member leaves v as it is.
func (f fields) take(name string, v any) error {
	raw, ok := f[name]
	if !ok {
		return nil
	}
	delete(f, name)
	if json.Unmarshal(raw, v) != nil {
		return driver.Invalid(name)
	}
	return nil
}

// only takes a member that may be there only with one of these values, which ask for nothing.
func (f fields) only(name string, values ...string) error {
	raw, ok := f[name]
	if !ok {
		return nil
	}
	delete(f, name)
	if !slices.Contains(values, string(raw)) {
		return driver.Unsupported(name)
	}
	return nil
}

// left refuses the first member that nothing has read.
func (f fields) left() error {
	if len(f) == 0 {
		return nil
	}
	names := make([]string, 0, len(f))
	for name := range f {
		names = append(names, name)
	}
	slices.Sort(names)
	return driver.Unsupported(names[0])
}

// each calls f for the items of a list.
func each(raw json.RawMessage, what string, f func(i int, item json.RawMessage) error) error {
	var list []json.RawMessage
	if json.Unmarshal(raw, &list) != nil {
		return driver.Invalid(what)
	}
	for i, item := range list {
		if err := f(i, item); err != nil {
			return err
		}
	}
	return nil
}

// isString tells whether a value is a JSON string.
func isString(raw json.RawMessage) bool {
	return strings.HasPrefix(strings.TrimSpace(string(raw)), `"`)
}
