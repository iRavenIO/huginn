package jobs

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/errs"
)

// Objects is the part of the object store under <tenant>/huginn/. No error of it names an address.
type Objects interface {
	// Upload is an address that allows one PUT of exactly this many bytes of this media type, and the headers to
	// send with it.
	Upload(ctx context.Context, key, mediaType string, size int64, life time.Duration) (string, map[string]string, error)
	// Download is an address whose answer is saved and never rendered.
	Download(ctx context.Context, key, mediaType string, life time.Duration) (string, error)
	// Stat gives the size of an object and the mark of its content.
	Stat(ctx context.Context, key string) (size int64, mark string, found bool, err error)
	// Copy copies from to to, only while from still has the mark. The copy has the media type and nothing else
	// that the upload said of itself.
	Copy(ctx context.Context, from, to, mark, mediaType string) (bool, error)
	Delete(ctx context.Context, key string) error
	// Put writes an object of a length not known before, in parts of a bounded size.
	Put(ctx context.Context, key, mediaType string, r io.Reader) error
	List(ctx context.Context, prefix, after string) ([]blob.Object, error)
}

// shelf is the object store in the words of this package.
type shelf struct{ *blob.Store }

var errStore = errs.New("store_unavailable", map[string]any{"store": "object"})

// Open prepares the object store. It sends nothing. The addresses it signs lead to cfg.Endpoint, which callers
// must reach.
func Open(cfg blob.Config) (Objects, error) {
	store, err := blob.Open(cfg)
	if err != nil {
		return nil, errStore
	}
	return shelf{store}, nil
}

// The keys given to these are made of ids by this package.
func (s shelf) Upload(ctx context.Context, key, mediaType string, size int64, life time.Duration) (string, map[string]string, error) {
	headers := map[string]string{"Content-Type": mediaType, "Content-Length": strconv.FormatInt(size, 10)}
	signed := http.Header{}
	for name, v := range headers {
		signed.Set(name, v)
	}
	address, err := s.PresignPut(ctx, key, signed, life)
	if err != nil {
		return "", nil, errStore
	}
	return address, headers, nil
}

func (s shelf) Download(ctx context.Context, key, mediaType string, life time.Duration) (string, error) {
	address, err := s.PresignSave(ctx, key, mediaType, life)
	if err != nil {
		return "", errStore
	}
	return address, nil
}

func (s shelf) Stat(ctx context.Context, key string) (int64, string, bool, error) {
	o, err := s.Store.Stat(ctx, key)
	if errs.Is(err, "not_found") {
		return 0, "", false, nil
	}
	if err != nil {
		return 0, "", false, errStore
	}
	return o.Size, o.ETag, true, nil
}

func (s shelf) Copy(ctx context.Context, from, to, mark, mediaType string) (bool, error) {
	did, err := s.CopyIf(ctx, from, to, mark, mediaType)
	if err != nil {
		return false, errStore
	}
	return did, nil
}

func (s shelf) Put(ctx context.Context, key, mediaType string, r io.Reader) error {
	if err := s.PutAs(ctx, key, mediaType, r, -1); err != nil {
		return errStore
	}
	return nil
}
