//go:build integration

package app

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/testkit"

	"github.com/iRavenIO/huginn/internal/apitest"
	"github.com/iRavenIO/huginn/internal/jobs"
)

const files = "/huginn/v1/files"

type shelf struct {
	uploads map[string]upload
	*panel
	s       *jobs.Service
	h       http.Handler
	clock   *testkit.FakeClock
	objects *blob.Store
}

func newShelf(t *testing.T) *shelf {
	t.Helper()
	p := newPanel(t)
	stack := testkit.Stack(t)
	stack.Tenant = p.issuer.Tenant
	f := &shelf{uploads: map[string]upload{}, panel: p, clock: testkit.Clock(time.Now()), objects: stack.Blob("huginn")}
	number := func(n int64) func() int64 { return func() int64 { return n } }
	f.s = &jobs.Service{DB: p.db, Cache: p.cache, Clock: f.clock, Tenant: p.issuer.Tenant,
		KeepDays: number(30), MaxMB: number(1), MaxOpen: number(3), MaxTotalMB: number(2),
		Objects: func(context.Context) (jobs.Objects, error) {
			return jobs.Open(blob.Config{Endpoint: stack.Var("DEV_OBJECT_STORE_ENDPOINT"), Region: stack.Var("DEV_OBJECT_STORE_REGION"),
				Bucket: stack.Var("DEV_OBJECT_STORE_BUCKET"), AccessKey: stack.Var("DEV_OBJECT_STORE_ACCESS_KEY"),
				SecretKey: stack.Var("DEV_OBJECT_STORE_SECRET_KEY"), Tenant: p.issuer.Tenant, Product: "huginn"})
		}}
	rt := authz.NewRouter(authz.Deps{
		Limits:       httpx.Limits{Product: product, Cache: p.cache, Clock: clock.System{}},
		BaseURL:      p.issuer.Base,
		InstallState: func(context.Context) (string, error) { return "installed", nil },
		Verifier:     p.issuer.Verifier(),
	})
	f.s.Register(rt)
	f.h = rt.Public()
	// Whatever a test left in the object store goes.
	t.Cleanup(func() {
		for _, o := range f.listed("") {
			assert.NoError(t, f.objects.Delete(context.Background(), o))
		}
	})
	return f
}

// sweep runs the timer as on a new day: the mark of the last look for orphans has ended.
func (f *shelf) sweep() {
	f.t.Helper()
	require.NoError(f.t, f.cache.Del(f.t.Context(), "huginn:files:orphans:"+f.issuer.Tenant))
	require.NoError(f.t, f.s.Sweep(f.t.Context()))
}

func (f *shelf) listed(prefix string) (out []string) {
	all, err := f.objects.List(context.Background(), prefix, "")
	require.NoError(f.t, err)
	for _, o := range all {
		out = append(out, o.Key)
	}
	return out
}

// who is a caller: a credential and the user it names, if it names one with odin-user.
type who struct{ token, user string }

// do calls a route.
func (f *shelf) do(c who, method, path, body string) (int, map[string]any) {
	f.t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	if c.token != "" {
		r.Header.Set("Authorization", "Bearer "+c.token)
	}
	if c.user != "" {
		r.Header.Set("Odin-User", c.user)
	}
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	f.h.ServeHTTP(w, r)
	apitest.Answer(f.t, method, path, w.Code, w.Body.Bytes())
	var out map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &out)
	return w.Code, out
}

func (f *shelf) member() who {
	return who{token: f.issuer.Token(f.t, map[string]any{"role": "member", "sub": ids.New("usr")})}
}

func (f *shelf) key(scopes ...string) who { return who{token: f.issuer.Key(f.t, scopes...)} }

type upload struct {
	id, url string
	headers map[string]string
}

func (f *shelf) create(c who, mediaType string, size int) upload {
	f.t.Helper()
	status, out := f.do(c, "POST", files, `{"purpose":"input","media_type":"`+mediaType+`","bytes":`+strconv.Itoa(size)+`}`)
	require.Equal(f.t, 201, status, "%v", out)
	file, up := out["file"].(map[string]any), out["upload"].(map[string]any)
	require.Equal(f.t, "pending", file["state"])
	require.Equal(f.t, "PUT", up["method"])
	u := upload{id: id(file), url: up["url"].(string), headers: map[string]string{}}
	for k, v := range up["headers"].(map[string]any) {
		u.headers[k] = v.(string)
	}
	f.uploads[u.id] = u
	return u
}

// put sends bytes to the object store as the caller would.
func put(t *testing.T, address string, headers map[string]string, body string) int {
	t.Helper()
	r, err := http.NewRequest(http.MethodPut, address, strings.NewReader(body))
	require.NoError(t, err)
	for k, v := range headers {
		if k != "Content-Length" {
			r.Header.Set(k, v)
		}
	}
	resp, err := http.DefaultClient.Do(r)
	require.NoError(t, err)
	_ = resp.Body.Close()
	return resp.StatusCode
}

// stored is a ready file of a caller.
func (f *shelf) stored(c who, content string) string {
	f.t.Helper()
	u := f.create(c, "text/plain", len(content))
	require.Equal(f.t, 200, put(f.t, u.url, u.headers, content))
	status, out := f.do(c, "POST", files+"/"+u.id+"/complete", "")
	require.Equal(f.t, 200, status, "%v", out)
	return u.id
}

func (f *shelf) content(c who, file string) (*http.Response, string) {
	f.t.Helper()
	status, out := f.do(c, "GET", files+"/"+file+"/content", "")
	require.Equal(f.t, 200, status, "%v", out)
	resp, err := http.Get(out["url"].(string))
	require.NoError(f.t, err)
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	require.NoError(f.t, err)
	return resp, string(b)
}

func code(out map[string]any) any {
	e, _ := out["error"].(map[string]any)
	return e["code"]
}

func TestFile_UploadDirect_Complete(t *testing.T) {
	f := newShelf(t)
	var logs safeBuffer
	logx.Setup(&logs, "jobs", true)
	t.Cleanup(func() { logx.Setup(os.Stdout, "jobs", false) })
	c := f.member()
	u := f.create(c, "text/html", 11)
	_, out := f.do(c, "GET", files+"/"+u.id+"/content", "")
	assert.Equal(t, "invalid_request", code(out), "a pending file has no content")
	require.Equal(t, 200, put(t, u.url, u.headers, "<p>hello</p"))
	status, done := f.do(c, "POST", files+"/"+u.id+"/complete", "")
	require.Equal(t, 200, status, "%v", done)
	assert.Equal(t, "ready", done["state"])
	_, again := f.do(c, "POST", files+"/"+u.id+"/complete", "{}")
	assert.Equal(t, done, again)
	_, one := f.do(c, "GET", files+"/"+u.id, "")
	assert.Equal(t, done, one)
	resp, body := f.content(c, u.id)
	assert.Equal(t, "<p>hello</p", body)
	assert.Equal(t, "attachment", resp.Header.Get("Content-Disposition"))
	assert.Equal(t, "text/html", resp.Header.Get("Content-Type"))
	_, address := f.do(c, "GET", files+"/"+u.id+"/content", "")
	assert.Contains(t, address["url"], "X-Amz-Expires=300")
	assert.Contains(t, u.url, "X-Amz-Expires=900")
	assert.Len(t, f.listed(""), 1, "the upload is gone, the file is there")
	assert.Contains(t, logs.String(), "/huginn/v1/files", "the log is read")
	assert.NotContains(t, logs.String(), "X-Amz-", "no address in a log")
}

func TestFile_UploadAddress_BindsLengthAndType(t *testing.T) {
	f := newShelf(t)
	u := f.create(f.member(), "text/plain", 4)
	assert.Equal(t, 403, put(t, u.url, u.headers, "12345"))
	assert.Equal(t, 403, put(t, u.url, u.headers, "123"))
	assert.Equal(t, 403, put(t, u.url, map[string]string{"Content-Type": "text/html"}, "1234"))
	resp, err := http.Get(u.url)
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, 403, resp.StatusCode, "the address allows the write and nothing else")
	assert.Empty(t, f.listed(""))
}

func TestFile_SecondUpload_DoesNotChangeAReadyFile(t *testing.T) {
	f := newShelf(t)
	c := f.member()
	u := f.create(c, "text/plain", 5)
	require.Equal(t, 200, put(t, u.url, u.headers, "first"))
	status, _ := f.do(c, "POST", files+"/"+u.id+"/complete", "")
	require.Equal(t, 200, status)
	require.Equal(t, 200, put(t, u.url, u.headers, "other"))
	_, body := f.content(c, u.id)
	assert.Equal(t, "first", body)
	f.clock.Add(2 * time.Hour)
	f.sweep()
	assert.Len(t, f.listed(""), 1, "what was written afterwards is named by no row and goes")
	_, body = f.content(c, u.id)
	assert.Equal(t, "first", body)
}

func TestFile_Complete_AtOnce(t *testing.T) {
	f := newShelf(t)
	c := f.member()
	u := f.create(c, "text/plain", 2)
	require.Equal(t, 200, put(t, u.url, u.headers, "ab"))
	var wg sync.WaitGroup
	for range 6 {
		wg.Go(func() {
			status, out := f.do(c, "POST", files+"/"+u.id+"/complete", "")
			// One that comes after the winner removed the upload finds the file ready or nothing to take.
			if status != 200 {
				assert.Equal(t, "invalid_request", code(out))
			}
		})
	}
	wg.Wait()
	_, body := f.content(c, u.id)
	assert.Equal(t, "ab", body)
	assert.Len(t, f.listed("files/"), 1)
}

func TestFile_Complete_Mismatch(t *testing.T) {
	f := newShelf(t)
	c := f.member()
	u := f.create(c, "text/plain", 4)
	status, out := f.do(c, "POST", files+"/"+u.id+"/complete", "")
	assert.Equal(t, 400, status, "%v", out)
	// Whatever way an object of another size came to stand there, it is not taken.
	owner := f.listedOwner(u.url)
	require.NoError(t, f.objects.Put(t.Context(), "uploads/"+owner+"/"+u.id, bytes.NewReader([]byte("123456")), 6))
	status, out = f.do(c, "POST", files+"/"+u.id+"/complete", "")
	assert.Equal(t, 400, status)
	assert.Equal(t, "bytes", out["error"].(map[string]any)["details"].(map[string]any)["field"])
	_, one := f.do(c, "GET", files+"/"+u.id, "")
	assert.Equal(t, "pending", one["state"])
}

// listedOwner reads the owner's id out of an upload address: the path is made of ids only.
func (f *shelf) listedOwner(address string) string {
	_, rest, ok := strings.Cut(address, "/"+f.issuer.Tenant+"/huginn/uploads/")
	require.True(f.t, ok, "the path of an upload")
	owner, _, _ := strings.Cut(rest, "/")
	return owner
}

func TestFile_OnlyOwner(t *testing.T) {
	f := newShelf(t)
	owner := f.member()
	file := f.stored(owner, "mine")
	pending := f.create(owner, "text/plain", 1).id
	user := ids.New("usr")
	f.issuer.User(t, user, nil)
	t.Cleanup(func() { assert.NoError(t, f.cache.Del(context.Background(), testkit.UserEntry(user))) })
	acting := f.key("huginn.jobs.write", "act_for_user")
	others := map[string]who{"another user": f.member(), "a key": f.key("huginn.jobs.write"),
		"a key acting for another": {acting.token, user}, "the acting key alone": acting}
	for name, c := range others {
		for _, x := range [][2]string{{"GET", "/" + file}, {"GET", "/" + file + "/content"}, {"DELETE", "/" + file},
			{"POST", "/" + pending + "/complete"}, {"GET", "/fil_nonsense"}, {"GET", "/" + ids.New("fil")}} {
			status, out := f.do(c, x[0], files+x[1], "")
			assert.Equal(t, 404, status, "%s: %s %s", name, x[0], x[1])
			assert.Equal(t, "file_not_found", code(out), "%s: %s %s", name, x[0], x[1])
		}
	}
	// huginn.jobs.read shows the facts of everybody's files, never the content, and changes nothing.
	reader, admin := who{token: f.as("reader")}, who{token: f.owner}
	for name, c := range map[string]who{"a reader": reader, "the owner of the installation": admin,
		"a key that reads": f.key("huginn.jobs.read"), "a key that reads and writes": f.key("huginn.jobs.read", "huginn.jobs.write")} {
		status, one := f.do(c, "GET", files+"/"+file, "")
		assert.Equal(t, 200, status, name)
		assert.Equal(t, "ready", one["state"], name)
		status, out := f.do(c, "GET", files+"/"+file+"/content", "")
		assert.Equal(t, 404, status, name)
		assert.Equal(t, "file_not_found", code(out), name)
		status, _ = f.do(c, "DELETE", files+"/"+file, "")
		assert.Contains(t, []int{403, 404}, status, name)
	}
	// The file of a key that names a user is the user's, and not the key's.
	for_ := who{acting.token, user}
	theirs := f.stored(for_, "theirs")
	_, body := f.content(for_, theirs)
	assert.Equal(t, "theirs", body)
	status, _ := f.do(acting, "GET", files+"/"+theirs, "")
	assert.Equal(t, 404, status)
	_, one := f.do(for_, "GET", files+"/"+theirs, "")
	assert.Equal(t, user, one["user"])
	assert.NotContains(t, one, "key")
	// Without the scope there is no file at all.
	status, out := f.do(f.key("huginn.call"), "POST", files, `{"purpose":"input","media_type":"text/plain","bytes":1}`)
	assert.Equal(t, 403, status, "%v", out)
	status, _ = f.do(f.key("huginn.call"), "GET", files+"/"+file, "")
	assert.Equal(t, 403, status)
	status, _ = f.do(who{}, "GET", files+"/"+file, "")
	assert.Equal(t, 401, status)
	status, _ = f.do(owner, "DELETE", files+"/"+file, "")
	assert.Equal(t, 204, status)
	status, _ = f.do(owner, "GET", files+"/"+file, "")
	assert.Equal(t, 404, status)
}

func TestFile_Refused(t *testing.T) {
	f := newShelf(t)
	c := f.member()
	for body, want := range map[string]string{
		`{"purpose":"input","media_type":"text","bytes":1}`:                       "invalid_request",
		`{"purpose":"input","media_type":"text/html; charset=utf-8","bytes":1}`:   "invalid_request",
		`{"purpose":"input","media_type":"text/plain\r\nx-a: 1","bytes":1}`:       "invalid_request",
		`{"purpose":"in put","media_type":"text/plain","bytes":1}`:                "invalid_request",
		`{"purpose":"input","media_type":"text/plain","bytes":0}`:                 "invalid_request",
		`{"purpose":"input","media_type":"text/plain","bytes":1,"name":"../x"}`:   "invalid_request",
		`{"purpose":"input","media_type":"text/plain","bytes":1048577}`:           "file_too_large",
		`{"purpose":"input","media_type":"text/plain","bytes":-9223372036854775}`: "invalid_request",
	} {
		_, out := f.do(c, "POST", files, body)
		assert.Equal(t, want, code(out), body)
	}
}

func TestFile_OpenUploads_Limited(t *testing.T) {
	f := newShelf(t)
	c := f.member()
	one := `{"purpose":"input","media_type":"text/plain","bytes":1}`
	var wg sync.WaitGroup
	var mu sync.Mutex
	got := map[int]int{}
	for range 8 {
		wg.Go(func() {
			status, _ := f.do(c, "POST", files, one)
			mu.Lock()
			defer mu.Unlock()
			got[status]++
		})
	}
	wg.Wait()
	assert.Equal(t, map[int]int{201: 3, 429: 5}, got)
	status, _ := f.do(f.member(), "POST", files, one)
	assert.Equal(t, 201, status, "each owner has its own")
}

func TestFile_Removed_AfterKeepDays_AndWithOwner(t *testing.T) {
	f := newShelf(t)
	c := f.member()
	kept := f.stored(c, "kept")
	never := f.create(c, "text/plain", 3)
	require.Equal(t, 200, put(t, never.url, never.headers, "abc"))
	orphan := "files/" + ids.New("usr") + "/" + ids.New("fil") + "/" + ids.New("obj")
	require.NoError(t, f.objects.Put(t.Context(), orphan, strings.NewReader("x"), 1))
	f.sweep()
	assert.Len(t, f.listed(""), 3, "nothing is due yet")

	f.clock.Add(25 * time.Hour)
	f.sweep()
	status, _ := f.do(c, "GET", files+"/"+never.id, "")
	assert.Equal(t, 404, status, "never completed, gone after a day")
	assert.Len(t, f.listed(""), 1)
	_, body := f.content(c, kept)
	assert.Equal(t, "kept", body)

	f.clock.Add(30 * 24 * time.Hour)
	status, _ = f.do(c, "GET", files+"/"+kept, "")
	assert.Equal(t, 404, status, "past its time it is not there, swept or not")
	f.sweep()
	assert.Empty(t, f.listed(""))
	assert.Empty(t, f.rows())
}

func (f *shelf) rows() []string { return read(f.t, f.db, "SELECT id FROM huginn_file") }

func TestFile_GoesWithItsOwner(t *testing.T) {
	f := newShelf(t)
	user, other := f.member(), f.member()
	key := f.key("huginn.jobs.write")
	f.stored(user, "one")
	open := f.create(user, "text/plain", 1)
	require.Equal(t, 200, put(t, open.url, open.headers, "x"))
	stays := f.stored(other, "two")
	gone := f.stored(key, "three")
	owner := f.listedOwner(open.url)
	keyID := f.listedOwner(f.create(key, "text/plain", 1).url)
	for _, m := range []queue.Message{
		{Type: "heimdall.user.deleted", Data: []byte(`{"user":"` + owner + `"}`)},
		{Type: "heimdall.key.revoked", Data: []byte(`{"key":"` + keyID + `"}`)},
	} {
		for range 2 {
			require.NoError(t, f.s.Deleted(t.Context(), m))
		}
	}
	assert.Equal(t, []string{stays}, f.rows())
	assert.Len(t, f.listed(""), 1)
	status, _ := f.do(key, "GET", files+"/"+gone, "")
	assert.Equal(t, 404, status)
	// A call that was under way leaves nothing behind.
	status, out := f.do(user, "POST", files, `{"purpose":"input","media_type":"text/plain","bytes":1}`)
	assert.Equal(t, 404, status, "%v", out)
	assert.Equal(t, []string{stays}, f.rows())
}

// A header that the signature does not cover must not turn the write into anything else: a copy of an object the
// caller knows the path of, or metadata that a download would repeat.
func TestFile_UploadAddress_NoOtherHeaderActs(t *testing.T) {
	f := newShelf(t)
	require.NoError(t, f.objects.Put(t.Context(), "secret/one", strings.NewReader("SECRET"), 6))
	c := f.member()
	u := f.create(c, "text/plain", 6)
	stack := testkit.Stack(t)
	source := "/" + stack.Var("DEV_OBJECT_STORE_BUCKET") + "/" + f.issuer.Tenant + "/huginn/secret/one"
	for _, body := range []string{"123456", ""} {
		headers := map[string]string{"Content-Type": "text/plain", "X-Amz-Copy-Source": source}
		assert.NotEqual(t, 200, put(t, u.url, headers, body), "a copy through an upload address, body %q", body)
	}
	status, out := f.do(c, "POST", files+"/"+u.id+"/complete", "")
	assert.Equal(t, 400, status, "%v", out)

	require.Equal(t, 200, put(t, u.url, map[string]string{"Content-Type": "text/plain", "Content-Encoding": "gzip",
		"Cache-Control": "public, max-age=999", "Content-Language": "x-marker"}, "123456"))
	status, _ = f.do(c, "POST", files+"/"+u.id+"/complete", "")
	require.Equal(t, 200, status)
	resp, body := f.content(c, u.id)
	assert.Equal(t, "123456", body)
	for _, name := range []string{"Content-Encoding", "Cache-Control", "Content-Language"} {
		assert.Empty(t, resp.Header.Get(name), name)
	}
}

// What an owner holds and has open together stays under the setting.
func TestFile_TotalPerOwner_Limited(t *testing.T) {
	f := newShelf(t)
	c := f.member()
	half := `{"purpose":"input","media_type":"text/plain","bytes":1048576}`
	first := f.create(c, "text/plain", 1<<20).id
	require.Equal(t, 200, put(t, f.uploads[first].url, f.uploads[first].headers, strings.Repeat("a", 1<<20)))
	status, _ := f.do(c, "POST", files+"/"+first+"/complete", "")
	require.Equal(t, 200, status)
	status, _ = f.do(c, "POST", files, half)
	require.Equal(t, 201, status)
	status, out := f.do(c, "POST", files, `{"purpose":"input","media_type":"text/plain","bytes":1}`)
	assert.Equal(t, 413, status)
	assert.Equal(t, "space_full", code(out))
	status, _ = f.do(f.member(), "POST", files, half)
	assert.Equal(t, 201, status, "each owner has its own")
	status, _ = f.do(c, "DELETE", files+"/"+first, "")
	require.Equal(t, 204, status)
	status, _ = f.do(c, "POST", files, half)
	assert.Equal(t, 201, status)
}

// The orphans are looked for once a day, by whichever copy comes first.
func TestFile_Orphans_OnceADay(t *testing.T) {
	f := newShelf(t)
	put := func() string {
		key := "files/" + ids.New("usr") + "/" + ids.New("fil") + "/" + ids.New("obj")
		require.NoError(t, f.objects.Put(t.Context(), key, strings.NewReader("x"), 1))
		return key
	}
	f.clock.Add(2 * time.Hour)
	put()
	f.sweep()
	assert.Empty(t, f.listed(""))
	late := put()
	require.NoError(t, f.s.Sweep(t.Context()))
	assert.Equal(t, []string{late}, f.listed(""), "not again today")
}
