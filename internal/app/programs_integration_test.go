//go:build integration

package app

import (
	"io"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/driver/fake"
)

// Every service as a real program: it starts, does one piece of its work and stops by SIGTERM with exit 0.
func TestServices_AsPrograms_DoTheirWork(t *testing.T) {
	e := newEstate(t)
	catalog := e.run("catalog")
	e.catalogued(catalog) // the panel's writes, published
	meter := e.run("meter")
	gateway := e.run("gateway")
	jobs := e.run("jobs")

	e.served(gateway)

	// The catalog service says what the call would get. The records and the counters below do not know of it.
	var tried map[string]any
	until(t, func() bool {
		var status int
		status, tried = send(e.owner, "POST", catalog.public, admin+"calls/try", `{"door":"openai_chat","body":`+chatCall+`,"caller":{"kind":"key"}}`)
		return status == 200
	})
	assert.Equal(t, "allowed", tried["outcome"], tried)
	first := tried["candidates"].([]any)[0].(map[string]any)
	assert.Equal(t, []any{e.providers[0], true}, []any{first["provider"], first["first"]})

	e.film.Script(fake.Answer{Body: `{"task_id":"t1"}`},
		fake.Answer{Body: `{"task":{"status":"succeeded","content":{"url":"` + e.film.URL + `/v.mp4"},"usage":{"output_seconds":5}}}`},
		fake.Answer{Body: "the film"})
	status, job := send(e.key, "POST", jobs.public, "/huginn/v1/jobs", clipJob)
	require.Equal(t, 202, status, job)
	at := "/huginn/v1/jobs/" + job["id"].(string)
	until(t, func() bool { _, job = send(e.key, "GET", jobs.public, at, ""); return job["state"] == "succeeded" })
	status, out := send(e.key, "GET", jobs.public, "/huginn/v1/files/"+job["result_file"].(string)+"/content", "")
	require.Equal(t, 200, status, out)
	res, err := http.Get(out["url"].(string))
	require.NoError(t, err)
	b, err := io.ReadAll(res.Body)
	require.NoError(t, err)
	_ = res.Body.Close()
	assert.Equal(t, "the film", string(b))

	// The meter wrote both records, and nothing stays held.
	e.balanced(2, chatCost+clipCost)

	for _, p := range []*proc{gateway, jobs, meter, catalog} {
		log := p.stop()
		assert.NotContains(t, log, "settlement_waits", p.name)
		assert.NotContains(t, log, "records_lost", p.name)
		assert.NotContains(t, log, "job.end_waits", p.name)
	}
}

// The gateway needs no other service to start. Without a meter nothing has said that the counters are right,
// so no call runs; once the meter comes, calls are served without a restart.
func TestGateway_StartsWithEveryOtherServiceAbsent(t *testing.T) {
	e := newEstate(t)
	catalog := e.run("catalog")
	e.catalogued(catalog)
	catalog.stop()

	gateway := e.run("gateway")
	status, code := e.call(gateway)
	assert.Equal(t, 503, status)
	assert.Equal(t, "meter_unavailable", code)
	assert.Empty(t, e.chat.Asked())

	e.run("meter")
	e.served(gateway)
	e.balanced(1, chatCost)
	gateway.stop()
}
