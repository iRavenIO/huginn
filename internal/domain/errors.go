package domain

import "github.com/iRavenIO/odin/pkg/errs"

// Huginn's codes. Every package that answers with one imports this package.
func init() {
	errs.Register("file_not_found", 404, "There is no such file.")
	errs.Register("job_not_found", 404, "There is no such job.")
	errs.Register("file_too_large", 413, "The file is too large.")
	errs.Register("space_full", 413, "There is no room left for this.")
	errs.Register("name_not_found", 404, "There is no such name, or it cannot be used here.")
	errs.Register("model_unavailable", 503, "No model can serve this call now.")
	errs.Register("upstream_error", 502, "Every provider that was tried failed.")
	errs.Register("upstream_timeout", 504, "The provider did not answer in time.")
	errs.Register("ceiling_reached", 429, "A spending ceiling is reached.")
	errs.Register("meter_unavailable", 503, "The cost of the call cannot be reserved now.")
	errs.Register("price_missing", 503, "A price that this call needs is not set.")
	errs.Register("guard_refused", 400, "A guard refused the call.")
	errs.Register("rule_refused", 403, "A rule refused the call.")
	errs.Register("override_not_allowed", 403, "The caller may not choose the route.")
	errs.Register("body_too_large", 413, "The request is too large.")
	errs.Register("frame_fixed", 409, "The frame of this run is fixed, and it is another one.")
	errs.Register("in_use", 409, "This is still used by something else.")
	errs.Register("catalogue_invalid", 400, "The change would leave the catalogue inconsistent.")
}
