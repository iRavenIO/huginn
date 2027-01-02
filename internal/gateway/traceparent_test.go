package gateway

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestStandard_TheHeaderOfOthers(t *testing.T) {
	const trace, span = "4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"
	good := "00-" + trace + "-" + span + "-01"
	for name, c := range map[string]struct {
		given  []string
		header string
		reads  bool
	}{
		"valid":                    {[]string{good}, "", true},
		"not sampled":              {[]string{"00-" + trace + "-" + span + "-00"}, "", true},
		"a later version":          {[]string{"cc-" + trace + "-" + span + "-01-what-comes"}, "", true},
		"a later version, as 00":   {[]string{"cc-" + trace + "-" + span + "-01"}, "", true},
		"none":                     {nil, "", false},
		"empty":                    {[]string{""}, "", false},
		"two of them":              {[]string{good, good}, "", false},
		"version ff":               {[]string{"ff-" + trace + "-" + span + "-01"}, "", false},
		"00 with more":             {[]string{good + "-more"}, "", false},
		"later, run together":      {[]string{"cc-" + trace + "-" + span + "-01more"}, "", false},
		"upper case":               {[]string{"00-4BF92F3577B34DA6A3CE929D0E0E4736-" + span + "-01"}, "", false},
		"short trace":              {[]string{"00-" + trace[1:] + "-" + span + "-01"}, "", false},
		"long span":                {[]string{"00-" + trace + "-" + span + "0-01"}, "", false},
		"no flags":                 {[]string{"00-" + trace + "-" + span}, "", false},
		"broken version":           {[]string{"0-" + trace + "-" + span + "-01"}, "", false},
		"zero trace":               {[]string{"00-00000000000000000000000000000000-" + span + "-01"}, "", false},
		"zero span":                {[]string{"00-" + trace + "-0000000000000000-01"}, "", false},
		"a line break":             {[]string{good + "\n"}, "", false},
		"beside Odin's trace":      {[]string{good}, "Odin-Trace-Id", false},
		"beside Odin's parent":     {[]string{good}, "Odin-Parent-Id", false},
		"beside Odin's own others": {[]string{good}, "Odin-Session-Id", true},
	} {
		h := http.Header{}
		for _, v := range c.given {
			h.Add("traceparent", v)
		}
		if c.header != "" {
			h.Set(c.header, "mine")
		}
		gotTrace, gotParent := standard(h)
		if c.reads {
			assert.Equal(t, []string{trace, span}, []string{gotTrace, gotParent}, name)
		} else {
			assert.Empty(t, gotTrace+gotParent, name)
		}
	}
}
