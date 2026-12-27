package jobs

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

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

// shelf signs and copies, which pkg/blob cannot; it deletes and lists with it.
type shelf struct {
	*blob.Store
	c              *minio.Client
	bucket, prefix string
}

var errStore = errs.New("store_unavailable", map[string]any{"store": "object"})

// Open prepares the object store. It sends nothing. The addresses it signs lead to cfg.Endpoint, which callers
// must reach.
func Open(cfg blob.Config) (Objects, error) {
	store, err := blob.Open(cfg)
	if err != nil {
		return nil, errStore
	}
	u, err := url.Parse(cfg.Endpoint)
	if err != nil {
		return nil, errStore
	}
	lookup := minio.BucketLookupPath
	if cfg.VirtualHost {
		lookup = minio.BucketLookupDNS
	}
	c, err := minio.New(u.Host, &minio.Options{Creds: credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Secure: u.Scheme == "https", Region: cfg.Region, BucketLookup: lookup})
	if err != nil {
		return nil, errStore
	}
	return shelf{store, c, cfg.Bucket, cfg.Tenant + "/" + cfg.Product + "/"}, nil
}

// The keys given to these are made of ids by this package.
func (s shelf) Upload(ctx context.Context, key, mediaType string, size int64, life time.Duration) (string, map[string]string, error) {
	headers := map[string]string{"Content-Type": mediaType, "Content-Length": strconv.FormatInt(size, 10)}
	signed := http.Header{}
	for name, v := range headers {
		signed.Set(name, v)
	}
	u, err := s.c.PresignHeader(ctx, http.MethodPut, s.bucket, s.prefix+key, life, nil, signed)
	if err != nil {
		return "", nil, errStore
	}
	return u.String(), headers, nil
}

func (s shelf) Download(ctx context.Context, key, mediaType string, life time.Duration) (string, error) {
	u, err := s.c.PresignedGetObject(ctx, s.bucket, s.prefix+key, life,
		url.Values{"response-content-disposition": {"attachment"}, "response-content-type": {mediaType}})
	if err != nil {
		return "", errStore
	}
	return u.String(), nil
}

func (s shelf) Stat(ctx context.Context, key string) (int64, string, bool, error) {
	o, err := s.c.StatObject(ctx, s.bucket, s.prefix+key, minio.StatObjectOptions{})
	if err != nil {
		if minio.ToErrorResponse(err).StatusCode == http.StatusNotFound {
			return 0, "", false, nil
		}
		return 0, "", false, errStore
	}
	return o.Size, o.ETag, true, nil
}

func (s shelf) Copy(ctx context.Context, from, to, mark, mediaType string) (bool, error) {
	_, err := s.c.CopyObject(ctx, minio.CopyDestOptions{Bucket: s.bucket, Object: s.prefix + to,
		ReplaceMetadata: true, UserMetadata: map[string]string{"Content-Type": mediaType}},
		minio.CopySrcOptions{Bucket: s.bucket, Object: s.prefix + from, MatchETag: mark})
	if err != nil {
		if code := minio.ToErrorResponse(err).StatusCode; code == http.StatusPreconditionFailed || code == http.StatusNotFound {
			return false, nil
		}
		return false, errStore
	}
	return true, nil
}

// partSize is what Put holds in memory of an object.
const partSize = 16 << 20

func (s shelf) Put(ctx context.Context, key, mediaType string, r io.Reader) error {
	_, err := s.c.PutObject(ctx, s.bucket, s.prefix+key, r, -1,
		minio.PutObjectOptions{ContentType: mediaType, PartSize: partSize, NumThreads: 1})
	if err != nil {
		return errStore
	}
	return nil
}
