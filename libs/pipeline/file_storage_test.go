package pipeline_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/greatacademy/pipego/libs/pipeline"
)

func TestLocalFileStorageLifecycleAndSessionCleanup(t *testing.T) {
	dir := t.TempDir()
	st, err := pipeline.NewLocalFileStorage(dir, 1024)
	if err != nil {
		t.Fatalf("NewLocalFileStorage: %v", err)
	}

	ctx := context.Background()
	meta, err := st.Save(ctx, "sess-1", "../secret/photo.png", "", strings.NewReader("png-bytes"))
	if err != nil {
		t.Fatalf("Save: %v", err)
	}
	if meta.Filename != "photo.png" || meta.Size != 9 || meta.ContentType != "image/png" {
		t.Fatalf("unexpected stored file metadata: %+v", meta)
	}

	// Oversized file is rejected.
	if _, err := st.Save(ctx, "sess-1", "big.bin", "", bytes.NewReader(make([]byte, 2048))); !errors.Is(err, pipeline.ErrFileTooLarge) {
		t.Fatalf("expected ErrFileTooLarge, got %v", err)
	}

	rc, gotMeta, err := st.Open(ctx, meta.ID)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	raw, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(raw) != "png-bytes" || gotMeta.ID != meta.ID {
		t.Fatalf("unexpected open result: %q %+v", string(raw), gotMeta)
	}

	if err := st.DeleteSession(ctx, "sess-1"); err != nil {
		t.Fatalf("DeleteSession: %v", err)
	}
	if _, _, err := st.Open(ctx, meta.ID); !errors.Is(err, pipeline.ErrFileNotFound) {
		t.Fatalf("expected ErrFileNotFound after DeleteSession, got %v", err)
	}
}

func TestHandleFileUploadHTTPMultipart(t *testing.T) {
	st, err := pipeline.NewLocalFileStorage(t.TempDir(), 4096)
	if err != nil {
		t.Fatalf("NewLocalFileStorage: %v", err)
	}

	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	fw, err := mw.CreateFormFile("file", "notes.txt")
	if err != nil {
		t.Fatalf("CreateFormFile: %v", err)
	}
	_, _ = fw.Write([]byte("hello upload"))
	_ = mw.Close()

	req := httptest.NewRequest(http.MethodPost, "/sessions/s1/files", &body)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	rec := httptest.NewRecorder()
	pipeline.HandleFileUploadHTTP(rec, req, st, "s1", 1<<20)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (%s)", rec.Code, rec.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal upload response: %v", err)
	}
	if resp["filename"] != "notes.txt" || resp["sessionId"] != "s1" || resp["fileId"] == "" {
		t.Fatalf("unexpected upload response: %+v", resp)
	}
}
