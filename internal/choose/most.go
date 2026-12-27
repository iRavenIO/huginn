package choose

import "github.com/iRavenIO/huginn/internal/domain"

// Most is an upper bound of what a call of at most this much text can cost at a route: every token of the input,
// and every one of the output, at the dearest price that it can be counted at. A route that does not price the
// text costs nothing here, and is no candidate.
func Most(r *domain.DocRoute, input, output int64) int64 {
	dearest := func(n int64, units ...string) (most int64) {
		for _, unit := range units {
			for _, t := range r.Prices[unit] {
				if t.TierFrom <= input {
					most = max(most, domain.Cost(n, t.Credits, t.Per))
				}
			}
		}
		return most
	}
	sum := add(dearest(input, "input_token", "cached_input_token", "cache_write_token"),
		dearest(output, "output_token", "reasoning_token"))
	return add(sum, dearest(1, "request"))
}
