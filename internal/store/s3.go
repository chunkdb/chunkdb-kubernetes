package store

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// Credentials are the keys of an S3 user. SessionToken is empty for a permanent one.
type Credentials struct{ AccessKeyID, SecretAccessKey, SessionToken string }

// S3Options describe a bucket.
type S3Options struct {
	// Endpoint is the URL of the service, such as https://s3.eu-central-1.amazonaws.com.
	Endpoint, Bucket string
	// AllowHTTP accepts an endpoint with http://, which sends the backups without encryption.
	AllowHTTP bool
	// Prefix comes before all keys. It is empty or ends with a slash.
	Prefix string
	// Region is needed only if the service does not tell it.
	Region string
	// Credentials is asked for each request, so that a renewed Secret works at once.
	Credentials func() (Credentials, error)
	// CA has more certificates that can sign the one of the service, in PEM.
	CA []byte
	// attempts limits the attempts of a request, for tests. Zero is the default of the client.
	attempts int
	// partSize is the size of a part, for tests. Zero fits it to the object.
	partSize uint64
}

// S3 is a store in a bucket.
type S3 struct {
	client  *minio.Client
	options S3Options
}

// OpenS3 checks the options. It sends nothing.
func OpenS3(options S3Options) (*S3, error) {
	endpoint, err := url.Parse(options.Endpoint)
	if err != nil || endpoint.Host == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" ||
		strings.Trim(endpoint.Path, "/") != "" || endpoint.Scheme != "https" && endpoint.Scheme != "http" {
		return nil, errors.New("the S3 endpoint is a URL such as https://s3.example.com, without a user, a path and a query")
	}
	if endpoint.Scheme == "http" && !options.AllowHTTP {
		return nil, errors.New("the S3 endpoint has no TLS, and HTTP is not allowed")
	}
	transport, err := minio.DefaultTransport(endpoint.Scheme == "https")
	if err != nil {
		return nil, err
	}
	if len(options.CA) > 0 {
		pool, err := x509.SystemCertPool()
		if err != nil {
			return nil, err
		}
		if !pool.AppendCertsFromPEM(options.CA) {
			return nil, errors.New("the CA for S3 has no certificate in PEM")
		}
		transport.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	}
	client, err := minio.New(endpoint.Host, &minio.Options{
		Creds:      credentials.New(provider{options.Credentials}),
		Secure:     endpoint.Scheme == "https",
		Region:     options.Region,
		Transport:  http.RoundTripper(transport),
		MaxRetries: options.attempts,
	})
	if err != nil {
		return nil, err
	}
	return &S3{client, options}, nil
}

// provider reads the credentials again for each request.
type provider struct{ read func() (Credentials, error) }

func (p provider) Retrieve() (credentials.Value, error) {
	value, err := p.read()
	return credentials.Value{AccessKeyID: value.AccessKeyID, SecretAccessKey: value.SecretAccessKey,
		SessionToken: value.SessionToken, SignerType: credentials.SignatureV4}, err
}

func (p provider) RetrieveWithCredContext(*credentials.CredContext) (credentials.Value, error) {
	return p.Retrieve()
}

func (p provider) IsExpired() bool { return true }

// failed adds the operation, and the code by which people find the reason.
func failed(operation, key string, err error) error {
	if err == nil {
		return nil
	}
	code := minio.ToErrorResponse(err).Code
	switch code {
	case "":
		return fmt.Errorf("S3: %s %s: %w", operation, key, err)
	case minio.NoSuchKey:
		return ErrNotFound
	}
	return fmt.Errorf("S3: %s %s: %s: %w", operation, key, code, err)
}

// Put uploads an object, a large one in parts. The service checks the MD5 sum of each part.
func (s *S3) Put(ctx context.Context, key string, body Body, size int64) error {
	// The client takes size as given.
	if end, err := body.Seek(0, io.SeekEnd); err != nil || end != size {
		return errors.Join(fmt.Errorf("write %s: %d bytes instead of %d", key, end, size), err)
	}
	if _, err := body.Seek(0, io.SeekStart); err != nil {
		return err
	}
	_, err := s.client.PutObject(ctx, s.options.Bucket, s.options.Prefix+key, body, size, minio.PutObjectOptions{
		ContentType: "application/octet-stream", SendContentMd5: true, PartSize: s.options.partSize,
	})
	return failed("write", key, err)
}

// Stat describes an object.
func (s *S3) Stat(ctx context.Context, key string) (Object, error) {
	info, err := s.client.StatObject(ctx, s.options.Bucket, s.options.Prefix+key, minio.StatObjectOptions{})
	if err != nil {
		return Object{}, failed("look for", key, err)
	}
	return Object{Key: key, Size: info.Size, Modified: info.LastModified}, nil
}

// Get reads an object.
func (s *S3) Get(ctx context.Context, key string, limit int64) ([]byte, error) {
	object, err := s.Open(ctx, key)
	if err != nil {
		return nil, err
	}
	defer object.Close()
	return readAll(object, limit)
}

// Open reads an object. A missing one is an error of the first read.
func (s *S3) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	object, err := s.client.GetObject(ctx, s.options.Bucket, s.options.Prefix+key, minio.GetObjectOptions{})
	if err != nil {
		return nil, failed("read", key, err)
	}
	return &s3Reader{object, key}, nil
}

// s3Reader explains the errors of a download.
type s3Reader struct {
	*minio.Object
	key string
}

func (r *s3Reader) Read(p []byte) (int, error) {
	n, err := r.Object.Read(p)
	if err != nil && err != io.EOF {
		err = failed("read", r.key, err)
	}
	return n, err
}

// List returns the objects of the bucket below the prefix.
func (s *S3) List(ctx context.Context, prefix string) ([]Object, error) {
	var objects []Object
	for info := range s.client.ListObjectsIter(ctx, s.options.Bucket, minio.ListObjectsOptions{Prefix: s.options.Prefix + prefix, Recursive: true}) {
		if info.Err != nil {
			return nil, failed("list", prefix, info.Err)
		}
		objects = append(objects, Object{Key: strings.TrimPrefix(info.Key, s.options.Prefix), Size: info.Size, Modified: info.LastModified})
	}
	// A list that ends early must not look complete.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	slices.SortFunc(objects, func(a, b Object) int { return strings.Compare(a.Key, b.Key) })
	return objects, nil
}

// Delete removes an object.
func (s *S3) Delete(ctx context.Context, key string) error {
	return failed("delete", key, s.client.RemoveObject(ctx, s.options.Bucket, s.options.Prefix+key, minio.RemoveObjectOptions{}))
}

// Unfinished returns the uploads in parts that nobody completed.
func (s *S3) Unfinished(ctx context.Context, prefix string) ([]Object, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var objects []Object
	for upload := range s.client.ListIncompleteUploads(ctx, s.options.Bucket, s.options.Prefix+prefix, true) {
		if upload.Err != nil {
			return nil, failed("list uploads of", prefix, upload.Err)
		}
		objects = append(objects, Object{Key: strings.TrimPrefix(upload.Key, s.options.Prefix), Size: upload.Size, Modified: upload.Initiated})
	}
	return objects, ctx.Err()
}

// Discard ends all uploads in parts of a key.
func (s *S3) Discard(ctx context.Context, key string) error {
	return failed("end the upload of", key, s.client.RemoveIncompleteUpload(ctx, s.options.Bucket, s.options.Prefix+key))
}
