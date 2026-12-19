package store

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeS3 is just enough of the S3 protocol (path-style PUT/GET/DELETE object)
// to exercise S3Blob through the REAL AWS SDK without any external service.
func fakeS3(t *testing.T) *httptest.Server {
	t.Helper()
	var mu sync.Mutex
	objects := map[string][]byte{}

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		key := r.URL.Path // "/bucket/key..."
		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			objects[key] = body
			w.Header().Set("ETag", `"fake"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			body, ok := objects[key]
			if !ok {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusNotFound)
				fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code><Message>missing</Message><Key>%s</Key></Error>`, key)
				return
			}
			w.Header().Set("Content-Length", fmt.Sprint(len(body)))
			w.Write(body)
		case http.MethodDelete:
			delete(objects, key)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(ts.Close)
	return ts
}

func TestS3BlobAgainstFakeServer(t *testing.T) {
	ts := fakeS3(t)
	blob := NewS3Blob(NewR2Client(ts.URL, "AKIAFAKE", "secret"), "weave-test")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if _, err := blob.Get(ctx, "docs/missing/snapshot.json.gz"); err != ErrNotFound {
		t.Fatalf("missing key: err = %v, want ErrNotFound", err)
	}

	payload := bytes.Repeat([]byte("snapshot-bytes-"), 1000)
	if err := blob.Put(ctx, "docs/a/snapshot.json.gz", payload); err != nil {
		t.Fatal(err)
	}
	got, err := blob.Get(ctx, "docs/a/snapshot.json.gz")
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("round trip failed: err=%v len(got)=%d want %d", err, len(got), len(payload))
	}

	// Overwrite replaces the object.
	if err := blob.Put(ctx, "docs/a/snapshot.json.gz", []byte("v2")); err != nil {
		t.Fatal(err)
	}
	if got, _ := blob.Get(ctx, "docs/a/snapshot.json.gz"); string(got) != "v2" {
		t.Fatalf("overwrite: got %q", got)
	}
}

// A full Store on top of the S3 adapter: encode, upload, download, decode.
func TestStoreOverS3Blob(t *testing.T) {
	ts := fakeS3(t)
	s := New(NewS3Blob(NewR2Client(ts.URL, "k", "s"), "weave-test"), nil)
	ops, del := sampleSnapshot(t)

	if err := s.Save(context.Background(), "my-doc", ops, del); err != nil {
		t.Fatal(err)
	}
	got, gotDel, err := s.Load(context.Background(), "my-doc")
	if err != nil || len(got) != len(ops) || len(gotDel) != len(del) {
		t.Fatalf("got %d/%d ops/deleted err=%v, want %d/%d", len(got), len(gotDel), err, len(ops), len(del))
	}
}

// Against the real Cloudflare R2 (skipped unless configured). I could not run
// this one in CI; run it yourself once:
//
//	R2_TEST_ENDPOINT=https://<account>.r2.cloudflarestorage.com R2_TEST_BUCKET=... \
//	R2_TEST_KEY_ID=... R2_TEST_SECRET=... go test ./store -run RealR2 -v
func TestRealR2RoundTrip(t *testing.T) {
	endpoint := os.Getenv("R2_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("set R2_TEST_ENDPOINT / R2_TEST_BUCKET / R2_TEST_KEY_ID / R2_TEST_SECRET to run against real R2")
	}
	blob := NewS3Blob(
		NewR2Client(endpoint, os.Getenv("R2_TEST_KEY_ID"), os.Getenv("R2_TEST_SECRET")),
		os.Getenv("R2_TEST_BUCKET"),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	key := fmt.Sprintf("test/%d/snapshot.json.gz", time.Now().UnixNano())
	t.Cleanup(func() { blob.Delete(context.Background(), key) })

	if _, err := blob.Get(ctx, key); err != ErrNotFound {
		t.Fatalf("missing key: err = %v, want ErrNotFound", err)
	}
	payload := []byte(strings.Repeat("r2-check-", 500))
	if err := blob.Put(ctx, key, payload); err != nil {
		t.Fatal(err)
	}
	got, err := blob.Get(ctx, key)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("round trip failed: %v", err)
	}
}
