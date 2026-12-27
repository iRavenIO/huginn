package driver

import (
	"encoding/json"
	"slices"
	"strconv"
	"strings"
)

// LastUserMessage are the parts of the last message of the user. A body in which none is found is taken whole.
func LastUserMessage(body []byte, parts []TextPart) []TextPart {
	var top map[string]json.RawMessage
	if json.Unmarshal(body, &top) != nil {
		return parts
	}
	for _, member := range []string{"messages", "contents", "input"} {
		var list []struct {
			Role string `json:"role"`
		}
		if json.Unmarshal(top[member], &list) != nil {
			continue
		}
		for i := len(list) - 1; i >= 0; i-- {
			// A content of Gemini without a role is the user's.
			if list[i].Role != "user" && (member != "contents" || list[i].Role != "") {
				continue
			}
			prefix := "/" + member + "/" + strconv.Itoa(i) + "/"
			last := slices.DeleteFunc(slices.Clone(parts), func(p TextPart) bool { return !strings.HasPrefix(p.Pointer, prefix) })
			if len(last) > 0 {
				return last
			}
			return parts
		}
	}
	return parts
}
