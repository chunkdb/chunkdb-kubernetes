package store

import (
	"bytes"
	"crypto/md5"
	"encoding/base64"
	"encoding/pem"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// service is a small S3 service with one bucket. Everything else is refused.
type service struct {
	*httptest.Server
	mu      sync.Mutex
	objects map[string][]byte
	uploads map[string]*upload
	tokens  []string
	// before answers a request instead of the service if it returns true. after does it once the request has had its effect.
	before, after func(w http.ResponseWriter, r *http.Request) bool
	// page is the number of keys in one answer to a list.
	page int
}

type upload struct {
	key   string
	parts map[int][]byte
}

func startService(t *testing.T) *service {
	t.Helper()
	s := &service{objects: map[string][]byte{}, uploads: map[string]*upload{}, page: 2}
	s.Server = httptest.NewTLSServer(s)
	t.Cleanup(s.Close)
	return s
}

func (s *service) options() S3Options {
	return S3Options{
		Endpoint: s.URL, Bucket: "maps", Prefix: "world/", Region: "eu-test-1", attempts: 1, partSize: 5 << 20,
		CA:          pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw}),
		Credentials: func() (Credentials, error) { return Credentials{"KEYID", "the-secret-key", "the-token"}, nil },
	}
}

func (s *service) open(t *testing.T, change func(*S3Options)) *S3 {
	t.Helper()
	options := s.options()
	if change != nil {
		change(&options)
	}
	bucket, err := OpenS3(options)
	if err != nil {
		t.Fatal(err)
	}
	return bucket
}

func refuse(w http.ResponseWriter, status int, code string) {
	w.WriteHeader(status)
	fmt.Fprintf(w, "<Error><Code>%s</Code><Message>refused</Message></Error>", code)
}

func (s *service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tokens = append(s.tokens, r.Header.Get("X-Amz-Security-Token"))
	if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential=KEYID/") {
		refuse(w, http.StatusForbidden, "InvalidAccessKeyId")
		return
	}
	body, _ := io.ReadAll(r.Body)
	if s.before != nil && s.before(w, r) {
		return
	}
	answer := httptest.NewRecorder()
	s.answer(answer, r, body)
	if s.after != nil && s.after(w, r) {
		return
	}
	for name, values := range answer.Header() {
		w.Header()[name] = values
	}
	w.WriteHeader(answer.Code)
	_, _ = w.Write(answer.Body.Bytes())
}

func (s *service) answer(w http.ResponseWriter, r *http.Request, body []byte) {
	path, found := strings.CutPrefix(r.URL.Path, "/maps/")
	if !found {
		refuse(w, http.StatusNotFound, "NoSuchBucket")
		return
	}
	query := r.URL.Query()
	id := query.Get("uploadId")
	sum := md5.Sum(body)
	send := func(value any) { _ = xml.NewEncoder(w).Encode(value) }
	modified := time.Date(2026, 12, 30, 3, 0, 0, 0, time.UTC)
	switch {
	case r.Method == http.MethodPut:
		if r.Header.Get("Content-Md5") != base64.StdEncoding.EncodeToString(sum[:]) {
			refuse(w, http.StatusBadRequest, "BadDigest")
			return
		}
		w.Header().Set("ETag", fmt.Sprintf(`"%x"`, sum))
		if id == "" {
			s.objects[path] = body
			return
		}
		number, _ := strconv.Atoi(query.Get("partNumber"))
		s.uploads[id].parts[number] = body
	case r.Method == http.MethodPost && query.Has("uploads"):
		id = "upload-" + strconv.Itoa(len(s.uploads)+1)
		s.uploads[id] = &upload{path, map[int][]byte{}}
		send(struct {
			XMLName  xml.Name `xml:"InitiateMultipartUploadResult"`
			UploadId string
		}{UploadId: id})
	case r.Method == http.MethodPost && s.uploads[id] != nil:
		var whole []byte
		for number := range len(s.uploads[id].parts) {
			whole = append(whole, s.uploads[id].parts[number+1]...)
		}
		s.objects[path] = whole
		delete(s.uploads, id)
		send(struct {
			XMLName xml.Name `xml:"CompleteMultipartUploadResult"`
			Bucket  string
			Key     string
			ETag    string
		}{Bucket: "maps", Key: path, ETag: `"whole-2"`})
	case r.Method == http.MethodDelete && id != "":
		delete(s.uploads, id)
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodDelete:
		delete(s.objects, path)
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodGet && query.Has("uploads"):
		type one struct {
			Key, UploadId string
			Initiated     time.Time
		}
		result := struct {
			XMLName xml.Name `xml:"ListMultipartUploadsResult"`
			Upload  []one
		}{}
		for id, upload := range s.uploads {
			if strings.HasPrefix(upload.key, query.Get("prefix")) {
				result.Upload = append(result.Upload, one{upload.key, id, modified})
			}
		}
		send(result)
	case r.Method == http.MethodGet && query.Get("list-type") == "2":
		type one struct {
			Key          string
			Size         int
			LastModified time.Time
		}
		result := struct {
			XMLName               xml.Name `xml:"ListBucketResult"`
			IsTruncated           bool
			NextContinuationToken string
			Contents              []one
		}{}
		var names []string
		for name := range s.objects {
			if strings.HasPrefix(name, query.Get("prefix")) && name > query.Get("continuation-token") {
				names = append(names, name)
			}
		}
		slices.Sort(names)
		if len(names) > s.page {
			names = names[:s.page]
			result.IsTruncated, result.NextContinuationToken = true, names[s.page-1]
		}
		for _, name := range names {
			result.Contents = append(result.Contents, one{name, len(s.objects[name]), modified})
		}
		send(result)
	case r.Method == http.MethodGet || r.Method == http.MethodHead:
		data, exists := s.objects[path]
		if !exists {
			refuse(w, http.StatusNotFound, "NoSuchKey")
			return
		}
		w.Header().Set("ETag", fmt.Sprintf(`"%x"`, md5.Sum(data)))
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Last-Modified", modified.Format(http.TimeFormat))
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		if r.Method == http.MethodGet {
			_, _ = w.Write(data)
		}
	default:
		refuse(w, http.StatusNotImplemented, "NotImplemented")
	}
}

func TestS3(t *testing.T) {
	s := startService(t)
	behaves(t, s.open(t, nil))
	if data := s.objects["world/a/two"]; string(data) != "second" {
		t.Errorf("the prefix is not used: %v", s.objects)
	}
	if !slices.Contains(s.tokens, "the-token") {
		t.Error("the session token is not sent")
	}
}

func TestS3InParts(t *testing.T) {
	s := startService(t)
	data := bytes.Repeat([]byte("0123456789abcdef"), 11<<16) // 11 MiB
	if err := s.open(t, nil).Put(t.Context(), "big", bytes.NewReader(data), int64(len(data))); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(s.objects["world/big"], data) || len(s.uploads) != 0 {
		t.Errorf("%d bytes arrived, %d uploads stay", len(s.objects["world/big"]), len(s.uploads))
	}

	s.before = func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Query().Get("partNumber") == "2" {
			refuse(w, http.StatusForbidden, "QuotaExceeded")
			return true
		}
		return false
	}
	err := s.open(t, nil).Put(t.Context(), "other", bytes.NewReader(data), int64(len(data)))
	if err == nil || !strings.Contains(err.Error(), "QuotaExceeded") || s.objects["world/other"] != nil || len(s.uploads) != 0 {
		t.Errorf("a refused part: %v, %d uploads", err, len(s.uploads))
	}
}

func TestS3PutChecksTheSize(t *testing.T) {
	s := startService(t)
	for _, size := range []int64{6, 8} {
		if err := s.open(t, nil).Put(t.Context(), "one", strings.NewReader("content"), size); err == nil || len(s.objects) != 0 || len(s.tokens) != 0 {
			t.Errorf("%d bytes instead of 7: %v, %d requests", size, err, len(s.tokens))
		}
	}
}

func TestS3Unfinished(t *testing.T) {
	s := startService(t)
	bucket := s.open(t, nil)
	put(t, bucket, "one", "content")
	s.uploads["1"] = &upload{key: "world/one"}
	s.uploads["2"] = &upload{key: "world/one"}
	s.uploads["3"] = &upload{key: "world/one-more"}
	s.uploads["4"] = &upload{key: "other/one"}
	uploads, err := bucket.Unfinished(t.Context(), "one")
	if err != nil || len(uploads) != 3 || uploads[0].Modified.IsZero() {
		t.Errorf("%+v, %v", uploads, err)
	}
	if err := bucket.Discard(t.Context(), "one"); err != nil {
		t.Error(err)
	}
	if len(s.uploads) != 2 || s.uploads["3"] == nil || s.uploads["4"] == nil || len(s.objects) != 1 {
		t.Errorf("left: %v, %d objects", s.uploads, len(s.objects))
	}
}

func TestS3Fails(t *testing.T) {
	s := startService(t)
	refuseAll := func(status int, code string) func(http.ResponseWriter, *http.Request) bool {
		return func(w http.ResponseWriter, _ *http.Request) bool { refuse(w, status, code); return true }
	}
	bucket := s.open(t, nil)
	write := func() error { return bucket.Put(t.Context(), "one", strings.NewReader("content"), 7) }

	s.before = refuseAll(http.StatusBadRequest, "ExpiredToken")
	if err := write(); err == nil || !strings.Contains(err.Error(), "ExpiredToken") || strings.Contains(err.Error(), "the-") {
		t.Errorf("expired credential: %v", err)
	}
	if _, err := bucket.List(t.Context(), ""); err == nil {
		t.Error("a list with an expired credential looks empty")
	}
	if _, err := bucket.Unfinished(t.Context(), ""); err == nil {
		t.Error("a list of uploads with an expired credential looks empty")
	}
	// HEAD has no body with a code, so only the status speaks.
	s.before = refuseAll(http.StatusForbidden, "AccessDenied")
	if _, err := bucket.Stat(t.Context(), "one"); err == nil || errors.Is(err, ErrNotFound) {
		t.Errorf("a refused question looks like a missing object: %v", err)
	}

	// The answer is lost, but the object is there. The caller has to look.
	s.before, s.after = nil, refuseAll(http.StatusInternalServerError, "InternalError")
	if err := write(); err == nil {
		t.Error("an error after the upload went unnoticed")
	}
	s.after = nil
	if object, err := bucket.Stat(t.Context(), "one"); err != nil || object.Size != 7 {
		t.Errorf("%+v, %v", object, err)
	}
	if _, err := s.open(t, func(o *S3Options) { o.Bucket = "other" }).Stat(t.Context(), "one"); err == nil {
		t.Error("a missing bucket went unnoticed")
	}
}

// A Secret that changes during a long upload helps the next request.
func TestS3ReadsTheCredentialsAgain(t *testing.T) {
	s := startService(t)
	id := "OLD"
	bucket := s.open(t, func(o *S3Options) {
		o.Credentials = func() (Credentials, error) { return Credentials{AccessKeyID: id, SecretAccessKey: "x"}, nil }
	})
	if _, err := bucket.List(t.Context(), ""); err == nil || !strings.Contains(err.Error(), "InvalidAccessKeyId") {
		t.Errorf("wrong credential: %v", err)
	}
	id = "KEYID"
	if _, err := bucket.List(t.Context(), ""); err != nil {
		t.Errorf("renewed credential: %v", err)
	}
}

func TestS3ChecksTheCertificate(t *testing.T) {
	s := startService(t)
	bucket := s.open(t, func(o *S3Options) { o.CA = nil })
	if err := bucket.Put(t.Context(), "one", strings.NewReader("content"), 7); err == nil || !strings.Contains(err.Error(), "certificate") {
		t.Errorf("unknown certificate: %v", err)
	}
	if len(s.tokens) != 0 {
		t.Error("a credential went to a service that nobody checked")
	}
}

func TestS3RefusesOptions(t *testing.T) {
	credentials := func() (Credentials, error) { return Credentials{}, nil }
	plain := S3Options{Endpoint: "http://s3.example.com", Bucket: "maps", Credentials: credentials}
	if _, err := OpenS3(plain); err == nil {
		t.Error("an endpoint without TLS is accepted")
	}
	plain.AllowHTTP = true
	if _, err := OpenS3(plain); err != nil {
		t.Errorf("an endpoint without TLS that is allowed: %v", err)
	}
	for _, endpoint := range []string{"", "s3.example.com", "ftp://s3.example.com", "https://", "https://key@s3.example.com", "https://s3.example.com/maps", "https://s3.example.com/?a=b"} {
		if _, err := OpenS3(S3Options{Endpoint: endpoint, Bucket: "maps", Credentials: credentials}); err == nil {
			t.Errorf("%q is accepted", endpoint)
		}
	}
	if _, err := OpenS3(S3Options{Endpoint: (&url.URL{Scheme: "https", Host: "s3.example.com"}).String(), Bucket: "maps", Credentials: credentials, CA: []byte("no PEM")}); err == nil {
		t.Error("a CA without a certificate is accepted")
	}
}
