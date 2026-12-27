package pastcalls

import (
	"context"
	"net/http"
	"strings"

	"github.com/iRavenIO/odin/pkg/httpx"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/guards"
	"github.com/iRavenIO/huginn/internal/rules"
)

func (s *Service) tryRule(w http.ResponseWriter, r *http.Request) error {
	if _, _, err := member(r); err != nil {
		return err
	}
	var b ruleAsk
	if err := httpx.Decode(r, &b, maxBody); err != nil {
		return err
	}
	f, limit, err := window{b.From, b.To, b.Limit}.read(s.Clock.Now())
	if err != nil {
		return err
	}
	rows, err := s.rows(r)
	if err != nil {
		return err
	}
	now, then, moved, err := s.Catalog.DraftRules(rows, b.ID, b.Rule, b.Position)
	if err != nil {
		return err
	}
	doc := domain.Build(rows, s.Clock.Now())
	judge := func(c span) verdict {
		p := s.facts(doc, c)
		if !p.touchedBy(moved) {
			return verdict{}
		}
		before, open := rules.EvaluatePast(now, p.unknown, p.facts, p.also...)
		if open != "" {
			return verdict{skip: p.why(open)}
		}
		after, open := rules.EvaluatePast(then, p.unknown, p.facts, p.also...)
		if open != "" {
			return verdict{skip: p.why(open)}
		}
		switch was, is := outcome(before), outcome(after); {
		case was == is:
			return verdict{}
		case is.Refuse != "":
			return verdict{effect: refuses}
		}
		return verdict{effect: changes}
	}
	return s.answer(w, r, look{what: "rule", id: b.ID, filter: f, limit: limit, judge: func(context.Context) func(span) verdict { return judge }})
}

// outcome is what the rules did with a call: nothing without one that matched.
func outcome(r *rules.Rule) rules.Then {
	if r == nil {
		return rules.Then{}
	}
	return r.Then
}

// known is what a trace says of a call to the rules.
type known struct {
	facts map[string]any
	also  []map[string]any
	// question is why the fields that come from the question are not known, or empty when they are; noName says
	// that the name asked for is not known either.
	question       string
	noName, person bool
	caller         string
	groups         []string
}

// facts are those of the gateway (call.facts), as far as the trace holds them.
func (s *Service) facts(doc domain.Catalogue, c span) known {
	k := known{question: missing(c, c.Input, guards.Input), person: c.User != "", caller: c.Caller, groups: c.Groups}
	in := rules.Input{Name: c.Name, Door: c.Door, Stream: c.Stream, Caller: c.Caller, Key: c.Key, Tags: c.Tags}
	if k.person {
		in.User = &rules.User{Groups: append([]string{}, c.Groups...)}
	}
	asked := ""
	if k.question == "" || k.question == notReadable {
		if doc, err := driver.Parse([]byte(c.Input)); err != nil {
			k.question = notReadable
		} else if top, err := doc.Members(doc.Root(), nil); err == nil {
			if at, ok := driver.Find(top, "model"); ok {
				asked, _ = doc.String(at)
			}
		}
	}
	if k.question == "" {
		d, ok := s.Drivers.ForDoor(driver.Door(c.Door))
		k.question = notReadable
		if ok {
			if e, err := d.Estimate(driver.Request{Door: driver.Door(c.Door), Body: []byte(c.Input), Stream: c.Stream}); err == nil {
				k.question, in.HasTools, in.HasImages, in.InputTokens = "", e.HasTools, e.HasImages, e.InputTokens
			}
		}
	}
	// The trace names what served. That is what was asked for unless a rule gave it.
	switch {
	case asked != "":
		in.Name = asked
	case c.Rule != "" || c.Name == "":
		k.noName = true
	}
	k.facts = rules.Facts(in)
	if !k.noName {
		k.also = rules.Aliases(in, rules.Holding(doc, in.Name, s.ModelSlugs != nil && s.ModelSlugs()))
	}
	return k
}

// unknown says which fields the trace does not hold. A role and an attribute are not looked up: today's need
// not be those of that day.
func (k known) unknown(field string) ([]any, bool) {
	switch field {
	case "name":
		return nil, k.noName
	case "has_tools", "has_images", "input_tokens":
		return nil, k.question != ""
	case "user.groups":
		// The gateway keeps this many of a caller's groups in a trace, so there may be more.
		if len(k.groups) >= rules.KeptGroups {
			return []any{rules.Some(k.groups)}, true
		}
	case "caller":
		switch k.caller {
		case "user_key":
			// A trace says the same of a user's own key and of an installation key that names a user.
			return []any{"user_key", "key"}, true
		case "":
			return []any{"user", "user_key", "key"}, true
		}
	}
	return nil, k.person && (field == "user.role" || strings.HasPrefix(field, "user.attr."))
}

func (k known) why(field string) string {
	if field == "caller" || strings.HasPrefix(field, "user.") {
		return userFacts
	}
	if k.question != "" {
		return k.question
	}
	return notReadable
}

// touchedBy tells whether one of the rules may match. If none does, the call has one result with and without
// the draft, whatever the other rules say.
func (k known) touchedBy(list []rules.Rule) bool {
	for _, r := range list {
		if matches, open := r.Judge(k.unknown, k.facts, k.also...); matches || open != "" {
			return true
		}
	}
	return false
}
