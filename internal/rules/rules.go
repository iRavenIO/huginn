// Package rules reads, checks and matches the rules of a call. The gateway and
// rules/try run the same functions.
package rules

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/iRavenIO/huginn/internal/domain"
)

// The tags of a call. The form of a name is that of a tag in Saga.
const (
	MaxTags     = 8
	maxTagValue = 64
	tagHeader   = "Odin-Tag-"
)

var (
	tagName = regexp.MustCompile(`^[a-z0-9_]{1,32}$`)
	// An attribute of a user has this form of name.
	attrName = regexp.MustCompile(`^[a-z][a-z0-9_]{0,39}$`)
	reason   = regexp.MustCompile(`^[a-z0-9_.-]{1,64}$`)
	decimal  = regexp.MustCompile(`^-?[0-9]+(\.[0-9]+)?$`)
)

// ReadTags reads the headers odin-tag-<name>. With more than eight, a name not of the form or a value of more
// than 64 characters it names the header that is refused. It is the one reading of the tags.
func ReadTags(h http.Header) (tags map[string]string, bad string) {
	var headers []string
	for name := range h {
		if strings.HasPrefix(name, tagHeader) {
			headers = append(headers, name)
		}
	}
	slices.Sort(headers)
	tags = map[string]string{}
	for _, header := range headers {
		name := strings.ToLower(header[len(tagHeader):])
		if len(tags) == MaxTags || !ValidTag(name, h.Get(header)) {
			return nil, strings.ToLower(header[:min(len(header), 64)])
		}
		tags[name] = h.Get(header)
	}
	return tags, ""
}

// ValidTag tells whether a name and a value may be a tag.
func ValidTag(name, value string) bool {
	return tagName.MatchString(name) && utf8.RuneCountInString(value) <= maxTagValue
}

// Input is what a rule may look at: the request and the caller, nothing else.
type Input struct {
	Name, Door                  string
	Stream, HasTools, HasImages bool
	InputTokens                 int64
	Caller                      string // user, user_key or key
	User                        *User  // nil without one
	Key                         string
	Tags                        map[string]string
}

// User is what is known of the user. An empty role and nil groups are not known.
type User struct {
	Role   string
	Groups []string
	Attrs  map[string]string
}

// Facts are the fields of a call by name. A value is a string, a bool, a float64 or a []string; a field that
// is not there is missing.
func Facts(in Input) map[string]any {
	f := map[string]any{"name": in.Name, "door": in.Door, "stream": in.Stream, "has_tools": in.HasTools,
		"has_images": in.HasImages, "input_tokens": float64(in.InputTokens), "caller": in.Caller}
	if in.Key != "" {
		f["key.id"] = in.Key
	}
	if u := in.User; u != nil {
		if u.Role != "" {
			f["user.role"] = u.Role
		}
		if u.Groups != nil {
			f["user.groups"] = u.Groups
		}
		for name, v := range u.Attrs {
			f["user.attr."+name] = v
		}
	}
	for name, v := range in.Tags {
		f["tag."+name] = v
	}
	return f
}

// Then is what a rule does.
type Then struct {
	UseName   string `json:"use_name,omitempty"`
	UsePolicy string `json:"use_policy,omitempty"`
	Refuse    string `json:"refuse,omitempty"`
}

type condition struct {
	field, op string
	value     any // by the op: a string, a bool, a float64, a []string or a []any
}

// Rule is a rule that was read. One that cannot be read matches nothing.
type Rule struct {
	ID         string
	Then       Then
	when       []condition
	unreadable bool
}

// The errors of Parse say which part of a rule is wrong.
var (
	ErrWhen = errors.New("rules: when")
	ErrThen = errors.New("rules: then")
)

func strict(raw []byte, v any) bool {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(v) != nil {
		return false
	}
	_, err := d.Token()
	return err == io.EOF
}

// The kinds of a field.
const (
	aString = iota
	aBool
	aNumber
	aList
	aText // an attribute or a tag: a string that gt and lt read as a number
)

func kindOf(field string) (int, bool) {
	switch field {
	case "name", "door", "caller", "user.role", "key.id":
		return aString, true
	case "stream", "has_tools", "has_images":
		return aBool, true
	case "input_tokens":
		return aNumber, true
	case "user.groups":
		return aList, true
	}
	if name, ok := strings.CutPrefix(field, "user.attr."); ok {
		return aText, attrName.MatchString(name)
	}
	if name, ok := strings.CutPrefix(field, "tag."); ok {
		return aText, tagName.MatchString(name)
	}
	return 0, false
}

func scalar(kind int, v any) bool {
	switch v.(type) {
	case string:
		return kind == aString || kind == aText || kind == aList
	case bool:
		return kind == aBool
	case float64:
		return kind == aNumber
	}
	return false
}

func strs(v any) ([]string, bool) {
	list, ok := v.([]any)
	out := make([]string, 0, len(list))
	for _, x := range list {
		s, isString := x.(string)
		ok = ok && isString
		out = append(out, s)
	}
	return out, ok
}

// typed checks that the value fits the field and the operator.
func typed(kind int, op string, v any) (any, bool) {
	switch op {
	case "exists":
		_, ok := v.(bool)
		return v, ok
	case "gt", "lt":
		_, ok := v.(float64)
		return v, ok && (kind == aNumber || kind == aText)
	case "eq", "ne":
		if kind == aList {
			return strs(v)
		}
		return v, scalar(kind, v)
	case "in", "not_in":
		list, ok := v.([]any)
		for _, x := range list {
			ok = ok && scalar(kind, x)
		}
		return v, ok
	}
	return nil, false
}

// Parse reads a rule and checks its fields, operators and the types of its values.
func Parse(r domain.Rule) (Rule, error) {
	out := Rule{ID: r.ID}
	var when []struct {
		Field string `json:"field"`
		Op    string `json:"op"`
		Value any    `json:"value"`
	}
	if !strict(r.When, &when) || when == nil {
		return out, ErrWhen
	}
	for _, w := range when {
		kind, known := kindOf(w.Field)
		v, fits := typed(kind, w.Op, w.Value)
		if !known || !fits {
			return out, ErrWhen
		}
		out.when = append(out.when, condition{w.Field, w.Op, v})
	}
	var then struct {
		UseName   *string `json:"use_name"`
		UsePolicy *string `json:"use_policy"`
		Refuse    *string `json:"refuse"`
	}
	if !strict(r.Then, &then) {
		return out, ErrThen
	}
	n, p, no := then.UseName, then.UsePolicy, then.Refuse
	switch {
	case n == nil && p == nil && no == nil, no != nil && (n != nil || p != nil),
		n != nil && *n == "", p != nil && !slices.Contains(domain.Policies, *p), no != nil && !reason.MatchString(*no):
		return out, ErrThen
	}
	for to, from := range map[*string]*string{&out.Then.UseName: n, &out.Then.UsePolicy: p, &out.Then.Refuse: no} {
		if from != nil {
			*to = *from
		}
	}
	return out, nil
}

// Compile reads the rules in their order, and names those that cannot be read.
func Compile(list []domain.Rule) (out []Rule, unread []string) {
	for _, r := range list {
		x, err := Parse(r)
		if err != nil {
			x = Rule{ID: r.ID, unreadable: true}
			unread = append(unread, r.ID)
		}
		out = append(out, x)
	}
	return out, unread
}

// number is a fact as a number: a number, or a text that is a decimal one.
func number(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case string:
		if !decimal.MatchString(x) {
			return 0, false
		}
		n, err := strconv.ParseFloat(x, 64)
		return n, err == nil && !math.IsInf(n, 0)
	}
	return 0, false
}

// member tells whether the fact, or any member of a list, is in the values.
func member(have any, values []any) bool {
	if list, ok := have.([]string); ok {
		return slices.ContainsFunc(list, func(s string) bool { return slices.Contains(values, any(s)) })
	}
	return slices.Contains(values, have)
}

// equal compares a list by its members, whatever their order.
func equal(have, value any) bool {
	if list, ok := have.([]string); ok {
		want, _ := value.([]string)
		return slices.Equal(slices.Sorted(slices.Values(list)), slices.Sorted(slices.Values(want)))
	}
	return have == value
}

func (c condition) holds(facts map[string]any) bool {
	have, there := facts[c.field]
	if c.op == "exists" {
		return there == c.value
	}
	if !there {
		return false
	}
	switch c.op {
	case "eq":
		return equal(have, c.value)
	case "ne":
		return !equal(have, c.value)
	case "in", "not_in":
		values, _ := c.value.([]any)
		return member(have, values) == (c.op == "in")
	}
	n, ok := number(have)
	limit, _ := c.value.(float64)
	return ok && (c.op == "gt" && n > limit || c.op == "lt" && n < limit)
}

// failed is the number of the first condition that does not hold, or -1.
func (r Rule) failed(facts map[string]any) int {
	return slices.IndexFunc(r.when, func(c condition) bool { return !c.holds(facts) })
}

// Match tells whether every condition of a rule holds.
func Match(r Rule, facts map[string]any) bool { return !r.unreadable && r.failed(facts) < 0 }

// Checked is what one rule said of a call. Failed is the number of its first condition that does not hold,
// from 0.
type Checked struct {
	Rule       string `json:"rule"`
	Matched    bool   `json:"matched"`
	Failed     *int   `json:"failed_condition,omitempty"`
	Unreadable bool   `json:"unreadable,omitempty"`
}

// Evaluate gives the first rule that matches, and what each rule up to it said. also are the same facts under
// other names of what is asked for (Holding): a rule matches when it matches for any one of them, all its
// conditions with the same one.
func Evaluate(list []Rule, facts map[string]any, also ...map[string]any) (*Rule, []Checked) {
	checked := []Checked{}
	for i := range list {
		c := Checked{Rule: list[i].ID, Unreadable: list[i].unreadable}
		if !c.Unreadable {
			matches := func(f map[string]any) bool { return list[i].failed(f) < 0 }
			if n := list[i].failed(facts); n >= 0 && !slices.ContainsFunc(also, matches) {
				c.Failed = &n
			} else {
				c.Matched = true
			}
		}
		checked = append(checked, c)
		if c.Matched {
			return &list[i], checked
		}
	}
	return nil, checked
}

// Unknown says of a field whether its value is not known, and which values it may have; none listed means any.
type Unknown func(field string) (values []any, unknown bool)

// KeptGroups is how many of a caller's groups a trace keeps.
const KeptGroups = 256

// Some is a list that is known in part: it holds these, and may hold more.
type Some []string

// may tells whether a condition holds, or that this cannot be known.
func (c condition) may(facts map[string]any, unknown Unknown) (holds, known bool) {
	values, is := unknown(c.field)
	if !is {
		return c.holds(facts), true
	}
	if len(values) == 0 {
		return false, false
	}
	if some, is := values[0].(Some); is {
		// The rest may be nothing, all that the condition asks for, or that and a group it does not name: the
		// answer is certain when it is the same for each.
		asked, _ := c.value.([]any)
		if list, is := c.value.([]string); is {
			for _, v := range list {
				asked = append(asked, v)
			}
		} else if v, is := c.value.(string); is {
			asked = []any{v}
		}
		all := slices.Clone([]string(some))
		for _, v := range asked {
			if s, is := v.(string); is && !slices.Contains(all, s) {
				all = append(all, s)
			}
		}
		values = []any{[]string(some), all, append(slices.Clone(all), "\x00")}
	}
	for i, v := range values {
		h := c.holds(map[string]any{c.field: v})
		if i > 0 && h != holds {
			return false, false
		}
		holds = h
	}
	return holds, true
}

// Judge tells whether a rule matches a past call of which some fields are not known. field is one of these
// where the answer depends on it, and empty where the answer is certain.
func (r Rule) Judge(unknown Unknown, facts map[string]any, also ...map[string]any) (matches bool, field string) {
	if r.unreadable {
		return false, ""
	}
	for _, f := range append([]map[string]any{facts}, also...) {
		fails, open := false, ""
		for _, c := range r.when {
			holds, known := c.may(f, unknown)
			fails = fails || known && !holds
			if !known && open == "" {
				open = c.field
			}
		}
		switch {
		case fails:
		case open == "":
			return true, ""
		default:
			field = open
		}
	}
	return false, field
}

// EvaluatePast is Evaluate for such a call. With a field nothing is known: a rule before the result needs it.
func EvaluatePast(list []Rule, unknown Unknown, facts map[string]any, also ...map[string]any) (first *Rule, field string) {
	for i := range list {
		switch matches, open := list[i].Judge(unknown, facts, also...); {
		case open != "":
			return nil, open
		case matches:
			return &list[i], ""
		}
	}
	return nil, ""
}

// Holding are the names that hold the model asked for by its slug: every enabled name whose chain has it,
// whoever may see it. A call by slug is judged for each of them too, so that no rule on a name is stepped past.
// What is a name, and any word while slugs are off, has none.
func Holding(cat domain.Catalogue, asked string, slugs bool) (names []string) {
	if !slugs || slices.ContainsFunc(cat.Names, func(n domain.DocName) bool { return n.Name == asked }) {
		return nil
	}
	i := slices.IndexFunc(cat.Models, func(m domain.DocModel) bool { return m.Slug == asked })
	if i < 0 {
		return nil
	}
	has := func(m domain.NameModel) bool { return m.Model == cat.Models[i].ID }
	for _, n := range cat.Names {
		if n.Enabled && slices.ContainsFunc(n.Models, has) {
			names = append(names, n.Name)
		}
	}
	return names
}

// Aliases are the facts of a call under each of the names.
func Aliases(in Input, names []string) (out []map[string]any) {
	for _, in.Name = range names {
		out = append(out, Facts(in))
	}
	return out
}

// NeedsAttrs tells whether a rule looks at an attribute of the user.
func NeedsAttrs(list []Rule) bool {
	return slices.ContainsFunc(list, func(r Rule) bool {
		return slices.ContainsFunc(r.when, func(c condition) bool { return strings.HasPrefix(c.field, "user.attr.") })
	})
}

// NeedsRecord tells whether a rule looks at what only the published record of a user says: the role and the
// attributes.
func NeedsRecord(list []Rule) bool {
	return NeedsAttrs(list) || slices.ContainsFunc(list, func(r Rule) bool {
		return slices.ContainsFunc(r.when, func(c condition) bool { return c.field == "user.role" })
	})
}
