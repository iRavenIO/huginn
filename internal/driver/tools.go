package driver

import (
	"strconv"
	"strings"
)

// The members of a tool definition and of a schema whose name the format gives. Any other name is the
// caller's own, so it is text that guards look at.
var toolKeywords = words("type function custom name description parameters strict inputschema cachecontrol " +
	"format properties required enum items additionalproperties anyof oneof allof not const default examples title " +
	"pattern minimum maximum minlength maxlength minitems maxitems $ref $defs definitions nullable " +
	"functiondeclarations parametersjsonschema response responsejsonschema patternproperties exclusiveminimum " +
	"exclusivemaximum uniqueitems prefixitems syntax definition grammar inputexamples deferloading propertyordering behavior")

var toolTypes = words("object array string number integer boolean null function custom text grammar ephemeral")

func words(list string) map[string]bool {
	out := map[string]bool{}
	for _, w := range strings.Fields(list) {
		out[w] = true
	}
	return out
}

// ToolTexts gives add every text of the tool definitions that stand at s. A description can be changed; a
// name, a value or a number of a schema is fixed, since a change would break the tool. A name of a member has
// a pointer that no value can have. It is false when an object cannot be read.
func ToolTexts(doc Document, pointer string, s Span, add func(TextPart, Span)) bool {
	return toolTexts(doc, pointer, "", s, add)
}

func toolTexts(doc Document, pointer, member string, s Span, add func(TextPart, Span)) bool {
	raw := doc.Raw(s)
	if text, ok := doc.String(s); ok {
		if member != "type" || !toolTypes[strings.ToLower(text)] {
			add(TextPart{Pointer: pointer, Text: text, Fixed: member != "description"}, s)
		}
		return true
	}
	if raw != "" && (raw[0] == '-' || raw[0] >= '0' && raw[0] <= '9') {
		add(TextPart{Pointer: pointer, Text: raw, Fixed: true}, s)
		return true
	}
	ok := true
	if strings.HasPrefix(raw, "{") {
		members, err := doc.Members(s, nil)
		ok = err == nil
		for _, m := range members {
			at := pointer + "/" + strings.ReplaceAll(strings.ReplaceAll(m.Name, "~", "~0"), "/", "~1")
			folded := strings.ToLower(strings.ReplaceAll(m.Name, "_", ""))
			if !toolKeywords[folded] {
				add(TextPart{Pointer: at + "~name", Text: m.Name, Fixed: true}, m.Value)
			}
			ok = toolTexts(doc, at, folded, m.Value, add) && ok
		}
	}
	doc.Items(s, func(i int, item Span) {
		ok = toolTexts(doc, pointer+"/"+strconv.Itoa(i), "", item, add) && ok
	})
	return ok
}
