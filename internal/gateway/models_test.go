package gateway

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/credential"

	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/domain"
)

func TestModels_DoorsAndNumberOfModels(t *testing.T) {
	model := func(id string, enabled bool, doors ...string) domain.DocModel {
		return domain.DocModel{Model: domain.Model{ID: id, Doors: doors, Enabled: enabled}}
	}
	name := &domain.DocName{ID: "nam_a", Name: "house", Enabled: true, VisibleTo: []byte(`["grp_a"]`),
		Models: []domain.NameModel{{Model: "mdl_b", Priority: 2}, {Model: "mdl_off", Priority: 0}, {Model: "mdl_a", Priority: 1}}}
	bare := &domain.DocName{ID: "nam_b", Name: "bare", Enabled: true, VisibleTo: []byte(`["grp_a"]`),
		Models: []domain.NameModel{{Model: "mdl_off"}}}
	index := &catalog.Index{ByName: map[string]*domain.DocName{"house": name, "bare": bare},
		Catalogue: domain.Catalogue{Models: []domain.DocModel{
			model("mdl_b", true, "openai_chat", "openai_responses"),
			model("mdl_a", true, "anthropic_messages", "openai_chat"),
			model("mdl_off", false, "embeddings"),
		}}}
	g := &Gateway{Config: Config{Catalogue: func() *catalog.Index { return index }}}
	list := func(group string) string {
		ctx := credential.With(t.Context(), credential.Caller{Kind: credential.User, User: "usr_a", Groups: []string{group}})
		w := httptest.NewRecorder()
		require.NoError(t, g.models(w, httptest.NewRequestWithContext(ctx, http.MethodGet, "/huginn/v1/models", nil)))
		return w.Body.String()
	}
	assert.JSONEq(t, `{"object":"list","data":[
		{"id":"bare","object":"model","created":0,"owned_by":"huginn","doors":[],"models":0},
		{"id":"house","object":"model","created":0,"owned_by":"huginn","models":2,
			"doors":["anthropic_messages","openai_chat","openai_responses"]}]}`, list("grp_a"))
	assert.JSONEq(t, `{"object":"list","data":[]}`, list("grp_b"))
}
