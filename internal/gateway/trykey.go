package gateway

// What the door says to the key of a try. Heimdall tells the facts of a named
// key, and the reader of credentials, which stands at the door of every call, judges them.

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"

	"github.com/iRavenIO/huginn/internal/asmember"
)

const (
	tellWithin = 5 * time.Second // for Heimdall
	mostKey    = 64 << 10
)

// errNotTold says that Heimdall did not tell. It holds no address, no token and no word of an answer.
var errNotTold = errors.New("gateway: Heimdall did not tell of the key")

// keyRecord is the published record of a key, in the form that the reader of credentials reads.
type keyRecord struct {
	KeyID     string   `json:"key_id"`
	User      *string  `json:"user"`
	Groups    []string `json:"groups"`
	Scopes    []string `json:"scopes"`
	ExpiresAt *int64   `json:"expires_at"`
}

// listedKey is what Heimdall tells of a key.
type listedKey struct {
	ID        string   `json:"id"`
	Owner     *string  `json:"owner_user"`
	Scopes    []string `json:"scopes"`
	ExpiresAt *string  `json:"expires_at"`
	RevokedAt *string  `json:"revoked_at"`
}

// listed asks Heimdall for the named key, by its id, with the token of the member who tries. Nil is a key that is
// not there, is another's, is revoked, or that the member may not see: nobody learns which. The error is errNotTold.
func (s *Tries) listed(ctx context.Context, token string, k tryCaller) (*keyRecord, error) {
	path := "/heimdall/v1/keys/" + k.Key // check has seen that it is the id of a key
	client, err := asmember.Client(s.BaseURL, 1, func(p string) bool { return p == path })
	if err != nil || token == "" {
		return nil, errNotTold
	}
	defer client.CloseIdleConnections()
	within := s.toldWithin
	if within == 0 {
		within = tellWithin
	}
	ctx, cancel := context.WithTimeout(ctx, within)
	defer cancel()
	r, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(s.BaseURL, "/")+path, nil)
	if err != nil {
		return nil, errNotTold
	}
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Accept", "application/json")
	resp, err := client.Do(r)
	if err != nil {
		return nil, errNotTold
	}
	defer func() { _ = resp.Body.Close() }()
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusForbidden, http.StatusNotFound:
		return nil, nil // what the member may not see is not there
	default:
		return nil, errNotTold
	}
	var one listedKey
	b, err := io.ReadAll(io.LimitReader(resp.Body, mostKey+1))
	if err != nil || len(b) > mostKey || json.Unmarshal(b, &one) != nil || one.ID == "" {
		return nil, errNotTold
	}
	if one.ID != k.Key {
		return nil, nil
	}
	return one.record(k)
}

// record is what Heimdall publishes of the key.
func (x listedKey) record(k tryCaller) (*keyRecord, error) {
	owner := ""
	if x.Owner != nil {
		owner = *x.Owner
	}
	if x.RevokedAt != nil || k.Kind == "key" && x.Owner != nil || k.Kind == "user_key" && owner != k.User {
		return nil, nil
	}
	out := &keyRecord{KeyID: x.ID, User: x.Owner, Scopes: x.Scopes}
	if out.Scopes == nil {
		out.Scopes = []string{}
	}
	if x.ExpiresAt != nil {
		at, err := time.Parse(time.RFC3339, *x.ExpiresAt)
		if err != nil {
			return nil, errNotTold
		}
		ms := at.UnixMilli()
		out.ExpiresAt = &ms
	}
	return out, nil
}

// oneKey is the cache as the reader of credentials sees it in a try: one key's record, whatever the secret, and
// all else as it is published. Nothing is written. Whatever the reader does not need panics on the nil Client.
type oneKey struct {
	cache.Client
	published cache.Client
	record    *keyRecord
}

var keyEntries = cache.Key("heimdall", "key", "")

func (c oneKey) Get(ctx context.Context, key string) (string, bool, error) {
	if !strings.HasPrefix(key, keyEntries) {
		return c.published.Get(ctx, key)
	}
	if c.record == nil {
		return "", false, nil
	}
	b, err := json.Marshal(c.record)
	return string(b), true, err
}

// SetNX is how the reader notes that a key was used today. This one was not.
func (oneKey) SetNX(context.Context, string, string, time.Duration) (bool, error) { return false, nil }

// secret stands in the place of the part of a key that only its holder has.
var secret = strings.Repeat("0", 43)

// atDoor lets the reader of credentials judge a key. The refusal is what the caller would get. The other error
// is of the cache: nothing can be said then.
func (s *Tries) atDoor(ctx context.Context, id, actFor string, record *keyRecord) (*errs.Error, error) {
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, "/", nil)
	if err != nil {
		return nil, err
	}
	r.Header.Set("Authorization", "Bearer odk_"+strings.TrimPrefix(id, "key_")+"_"+secret)
	if actFor != "" {
		r.Header.Set("Odin-User", actFor)
	}
	out, passed := &recorder{header: http.Header{}}, false
	reader := credential.NewVerifier(credential.Config{Tenant: s.Gateway.Tenant}, oneKey{published: s.Published, record: record}, s.Gateway.Clock)
	reader.Middleware(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		passed = credential.From(r.Context()).Key == id
	})).ServeHTTP(out, r)
	if passed {
		return nil, nil
	}
	var said struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if out.status < 400 || out.status >= 500 || json.Unmarshal(out.body.Bytes(), &said) != nil || said.Error.Code == "" {
		return nil, errs.New("cache_unavailable")
	}
	return errs.New(said.Error.Code), nil
}

// key finds what the door says to the key of the call and gives the caller the scopes that count. told is false
// when Heimdall did not tell of a named key: it is then taken to hold what the member wrote.
func (s *Tries) key(ctx context.Context, token string, k tryCaller, userThere bool, caller *credential.Caller) (refused *errs.Error, told bool, err error) {
	record := &keyRecord{KeyID: caller.Key, Scopes: slices.Clone(caller.Scopes)}
	if k.Kind == "user_key" {
		record.User = &caller.User
	}
	told = true
	if k.Key != "" {
		known, err := s.listed(ctx, token, k)
		switch {
		case err != nil:
			told = false
		case known == nil || k.Kind == "user_key" && !userThere:
			record = nil // the record of a user's own key goes with the user's
		default:
			record, caller.Scopes = known, known.Scopes
		}
	}
	actFor := ""
	if k.Kind == "key" {
		actFor = k.User
	}
	refused, err = s.atDoor(ctx, caller.Key, actFor, record)
	// The reader of credentials tells the request's log line who called: here it judged a key that did not call.
	httpx.SetCallerKind(ctx, string(credential.User))
	return refused, told, err
}
