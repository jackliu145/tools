package cont

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/s3"
)

var errTestObjectNotFound = errors.New("object not found")

type testCache struct {
	objects map[string]*s3.ObjectInfo
	getKeys []string
	deleted []string
}

func (c *testCache) GetKey(_ context.Context, _ string, key string) (*s3.ObjectInfo, error) {
	c.getKeys = append(c.getKeys, key)
	if object, ok := c.objects[key]; ok {
		return object, nil
	}
	return nil, errTestObjectNotFound
}

func (c *testCache) DelS3Key(_ context.Context, _ string, keys ...string) error {
	c.deleted = append(c.deleted, keys...)
	return nil
}

type copyCall struct {
	src string
	dst string
}

type testS3 struct {
	partSize     int64
	initiatedKey string
	completedKey string
	authSignKey  string
	copies       []copyCall
	copyETag     string
}

func (s *testS3) Engine() string { return "test" }

func (s *testS3) PartLimit() (*s3.PartLimit, error) { return &s3.PartLimit{}, nil }

func (s *testS3) InitiateMultipartUpload(_ context.Context, name string, _ *s3.PutOption) (*s3.InitiateMultipartUploadResult, error) {
	s.initiatedKey = name
	return &s3.InitiateMultipartUploadResult{Key: name, UploadID: "multipart-id"}, nil
}

func (s *testS3) CompleteMultipartUpload(_ context.Context, _ string, name string, _ []s3.Part) (*s3.CompleteMultipartUploadResult, error) {
	s.completedKey = name
	return &s3.CompleteMultipartUploadResult{Key: name}, nil
}

func (s *testS3) PartSize(_ context.Context, _ int64) (int64, error) { return s.partSize, nil }

func (s *testS3) AuthSign(_ context.Context, _ string, name string, _ time.Duration, _ []int) (*s3.AuthSignResult, error) {
	s.authSignKey = name
	return &s3.AuthSignResult{}, nil
}

func (s *testS3) PresignedPutObject(_ context.Context, _ string, _ time.Duration, _ *s3.PutOption) (*s3.PresignedPutResult, error) {
	return &s3.PresignedPutResult{URL: "https://example.test/upload", Header: http.Header{}}, nil
}

func (s *testS3) DeleteObject(_ context.Context, _ string) error { return nil }

func (s *testS3) CopyObject(_ context.Context, src string, dst string) (*s3.CopyObjectInfo, error) {
	s.copies = append(s.copies, copyCall{src: src, dst: dst})
	return &s3.CopyObjectInfo{Key: dst, ETag: s.copyETag}, nil
}

func (s *testS3) StatObject(_ context.Context, _ string) (*s3.ObjectInfo, error) {
	return nil, errTestObjectNotFound
}

func (s *testS3) IsNotFound(err error) bool { return errors.Is(err, errTestObjectNotFound) }

func (s *testS3) AbortMultipartUpload(_ context.Context, _, _ string) error { return nil }

func (s *testS3) ListUploadedParts(_ context.Context, _, _ string, _, _ int) (*s3.ListUploadedPartsResult, error) {
	return &s3.ListUploadedPartsResult{}, nil
}

func (s *testS3) AccessURL(_ context.Context, _ string, _ time.Duration, _ *s3.AccessURLOption) (string, error) {
	return "", nil
}

func (s *testS3) FormData(_ context.Context, _ string, _ int64, _ string, _ time.Duration) (*s3.FormData, error) {
	return &s3.FormData{FormData: map[string]string{}, Header: http.Header{}, URL: "", File: "", SuccessCodes: []int{}}, nil
}

func newTestController(partSize int64) (*Controller, *testCache, *testS3) {
	cache := &testCache{objects: make(map[string]*s3.ObjectInfo)}
	impl := &testS3{partSize: partSize}
	return New(cache, impl), cache, impl
}

func md5String(value string) string {
	sum := md5.Sum([]byte(value))
	return hex.EncodeToString(sum[:])
}

func TestInitiateUploadContentTypeWithExtensionNormalizesTargetKey(t *testing.T) {
	const hash = "b1c4226f83403d9d949613ae99849d02"
	tests := []struct {
		name      string
		extension string
		want      string
	}{
		{name: "empty", extension: "", want: "openim/data/hash/" + hash},
		{name: "leading dot", extension: ".jpg", want: "openim/data/hash/" + hash + ".jpg"},
		{name: "without dot", extension: "jpg", want: "openim/data/hash/" + hash + ".jpg"},
		{name: "uppercase", extension: "JPG", want: "openim/data/hash/" + hash + ".jpg"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			controller, _, _ := newTestController(10)
			result, err := controller.InitiateUploadContentTypeWithExtension(
				context.Background(), hash, 1, time.Minute, 0, "image/jpeg", tt.extension,
			)
			if err != nil {
				t.Fatalf("initiate upload: %v", err)
			}
			upload, err := parseMultipartUploadID(result.UploadID)
			if err != nil {
				t.Fatalf("parse upload ID: %v", err)
			}
			if upload.TargetKey != tt.want {
				t.Fatalf("target key = %q, want %q", upload.TargetKey, tt.want)
			}
		})
	}
}

func TestInitiateUploadContentTypeKeepsLegacyTargetKey(t *testing.T) {
	const hash = "b1c4226f83403d9d949613ae99849d02"
	controller, _, _ := newTestController(10)
	result, err := controller.InitiateUploadContentType(
		context.Background(), hash, 1, time.Minute, 0, "image/jpeg",
	)
	if err != nil {
		t.Fatalf("initiate upload: %v", err)
	}
	upload, err := parseMultipartUploadID(result.UploadID)
	if err != nil {
		t.Fatalf("parse upload ID: %v", err)
	}
	if upload.TargetKey != controller.HashPath(hash) {
		t.Fatalf("target key = %q, want %q", upload.TargetKey, controller.HashPath(hash))
	}
}

func TestInitiateUploadContentTypeWithExtensionRejectsInvalidExtension(t *testing.T) {
	const hash = "b1c4226f83403d9d949613ae99849d02"
	for _, extension := range []string{".", "../jpg", "j/pg", `j\pg`, "tar..gz", strings.Repeat("a", 33)} {
		t.Run(extension, func(t *testing.T) {
			controller, _, _ := newTestController(10)
			_, err := controller.InitiateUploadContentTypeWithExtension(
				context.Background(), hash, 1, time.Minute, 0, "image/jpeg", extension,
			)
			if err == nil {
				t.Fatal("expected invalid extension error")
			}
			if !errs.ErrArgs.Is(err) {
				t.Fatalf("error = %v, want argument error", err)
			}
		})
	}
}

func TestMultipartUploadUsesTargetKey(t *testing.T) {
	const hash = "b1c4226f83403d9d949613ae99849d02"
	controller, cache, impl := newTestController(10)
	result, err := controller.InitiateUploadContentTypeWithExtension(
		context.Background(), hash, 11, time.Minute, 1, "image/jpeg", ".jpg",
	)
	if err != nil {
		t.Fatalf("initiate upload: %v", err)
	}
	wantKey := controller.HashPath(hash) + ".jpg"
	if impl.initiatedKey != wantKey {
		t.Fatalf("multipart key = %q, want %q", impl.initiatedKey, wantKey)
	}
	if impl.authSignKey != wantKey {
		t.Fatalf("auth sign key = %q, want %q", impl.authSignKey, wantKey)
	}
	if len(cache.getKeys) != 1 || cache.getKeys[0] != wantKey {
		t.Fatalf("duplicate check keys = %v, want [%q]", cache.getKeys, wantKey)
	}
	upload, err := parseMultipartUploadID(result.UploadID)
	if err != nil {
		t.Fatalf("parse upload ID: %v", err)
	}
	if upload.TargetKey != wantKey {
		t.Fatalf("target key = %q, want %q", upload.TargetKey, wantKey)
	}
}

func TestMultipartCompleteUsesTargetKey(t *testing.T) {
	const partETag = "multipart-part-etag"
	hash := md5String(partETag)
	controller, _, impl := newTestController(10)
	initiate, err := controller.InitiateUploadContentTypeWithExtension(
		context.Background(), hash, 11, time.Minute, 1, "image/jpeg", ".jpg",
	)
	if err != nil {
		t.Fatalf("initiate upload: %v", err)
	}

	result, err := controller.CompleteUpload(context.Background(), initiate.UploadID, []string{partETag})
	if err != nil {
		t.Fatalf("complete upload: %v", err)
	}
	wantKey := controller.HashPath(hash) + ".jpg"
	if impl.completedKey != wantKey {
		t.Fatalf("completed key = %q, want %q", impl.completedKey, wantKey)
	}
	if result.Key != wantKey {
		t.Fatalf("result key = %q, want %q", result.Key, wantKey)
	}
}

func TestPresignedCompleteCopiesToTargetKey(t *testing.T) {
	const partETag = "uploaded-part-etag"
	hash := md5String(partETag)
	controller, cache, impl := newTestController(10)
	impl.copyETag = partETag
	initiate, err := controller.InitiateUploadContentTypeWithExtension(
		context.Background(), hash, 1, time.Minute, 0, "image/jpeg", ".jpg",
	)
	if err != nil {
		t.Fatalf("initiate upload: %v", err)
	}
	upload, err := parseMultipartUploadID(initiate.UploadID)
	if err != nil {
		t.Fatalf("parse upload ID: %v", err)
	}
	cache.objects[upload.Key] = &s3.ObjectInfo{Key: upload.Key, Size: 1, ETag: partETag}

	result, err := controller.CompleteUpload(context.Background(), initiate.UploadID, []string{partETag})
	if err != nil {
		t.Fatalf("complete upload: %v", err)
	}
	wantKey := controller.HashPath(hash) + ".jpg"
	if len(impl.copies) != 2 || impl.copies[1].dst != wantKey {
		t.Fatalf("copy calls = %+v, want second destination %q", impl.copies, wantKey)
	}
	if result.Key != wantKey {
		t.Fatalf("result key = %q, want %q", result.Key, wantKey)
	}
	if len(cache.deleted) != 1 || cache.deleted[0] != wantKey {
		t.Fatalf("cache deletions = %v, want [%q]", cache.deleted, wantKey)
	}
}

func TestInitiateUploadDuplicateCheckUsesTargetKey(t *testing.T) {
	const hash = "b1c4226f83403d9d949613ae99849d02"
	controller, cache, _ := newTestController(10)
	wantKey := controller.HashPath(hash) + ".jpg"
	cache.objects[wantKey] = &s3.ObjectInfo{Key: wantKey, Size: 1, ETag: hash}

	_, err := controller.InitiateUploadContentTypeWithExtension(
		context.Background(), hash, 1, time.Minute, 0, "image/jpeg", ".jpg",
	)
	var existsErr *HashAlreadyExistsError
	if !errors.As(err, &existsErr) {
		t.Fatalf("error = %v, want HashAlreadyExistsError", err)
	}
	if len(cache.getKeys) != 1 || cache.getKeys[0] != wantKey {
		t.Fatalf("duplicate check keys = %v, want [%q]", cache.getKeys, wantKey)
	}
}

func TestCompleteUploadSupportsLegacyUploadIDWithoutTargetKey(t *testing.T) {
	const partETag = "legacy-part-etag"
	hash := md5String(partETag)
	controller, _, impl := newTestController(10)
	legacyKey := controller.HashPath(hash)
	legacyUploadID := newMultipartUploadID(multipartUploadID{
		Type: UploadTypeMultipart,
		ID:   "legacy-upload-id",
		Key:  legacyKey,
		Size: 11,
		Hash: hash,
	})

	result, err := controller.CompleteUpload(context.Background(), legacyUploadID, []string{partETag})
	if err != nil {
		t.Fatalf("complete legacy upload: %v", err)
	}
	if impl.completedKey != legacyKey {
		t.Fatalf("completed key = %q, want %q", impl.completedKey, legacyKey)
	}
	if result.Key != legacyKey {
		t.Fatalf("result key = %q, want %q", result.Key, legacyKey)
	}
}

var _ s3.Interface = (*testS3)(nil)
var _ = url.Values{}
