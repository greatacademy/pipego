package pipeline

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// DefaultMaxUploadBytes is the default per-file size cap (20 MiB).
const DefaultMaxUploadBytes int64 = 20 << 20

// ErrFileNotFound is returned when an uploaded file ID does not exist.
var ErrFileNotFound = errors.New("uploaded file not found")

// ErrFileTooLarge is returned when an upload exceeds the configured byte limit.
var ErrFileTooLarge = errors.New("uploaded file exceeds maximum allowed size")

// StoredFile describes a file persisted by a FileStorage backend.
type StoredFile struct {
	ID          string    `json:"fileId"`
	SessionID   string    `json:"sessionId,omitempty"`
	Filename    string    `json:"filename"`
	ContentType string    `json:"contentType"`
	Size        int64     `json:"size"`
	CreatedAt   time.Time `json:"createdAt"`
}

// FileStorage persists session-scoped or global files uploaded by clients
// (matching Pipecat's FileStorage / /sessions/{sessionId}/files abstraction).
type FileStorage interface {
	Save(ctx context.Context, sessionID, filename, contentType string, r io.Reader) (*StoredFile, error)
	Open(ctx context.Context, fileID string) (io.ReadCloser, *StoredFile, error)
	Delete(ctx context.Context, fileID string) error
	DeleteSession(ctx context.Context, sessionID string) error
}

// LocalFileStorage stores uploaded files on the local filesystem under a
// dedicated root directory with per-session indexing and cleanup.
type LocalFileStorage struct {
	dir      string
	maxBytes int64

	mu        sync.RWMutex
	files     map[string]*StoredFile
	bySession map[string]map[string]struct{}
}

// NewLocalFileStorage creates root dir (if missing) and returns a LocalFileStorage.
func NewLocalFileStorage(dir string, maxBytes int64) (*LocalFileStorage, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, errors.New("file storage directory is required")
	}
	if maxBytes <= 0 {
		maxBytes = DefaultMaxUploadBytes
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("create uploads dir %q: %w", dir, err)
	}
	return &LocalFileStorage{
		dir:       dir,
		maxBytes:  maxBytes,
		files:     make(map[string]*StoredFile),
		bySession: make(map[string]map[string]struct{}),
	}, nil
}

// Save reads up to maxBytes from r, persists the file atomically, and records metadata.
func (s *LocalFileStorage) Save(ctx context.Context, sessionID, filename, contentType string, r io.Reader) (*StoredFile, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	id, err := randomFileID()
	if err != nil {
		return nil, err
	}
	cleanName := filepath.Base(strings.TrimSpace(filename))
	if cleanName == "" || cleanName == "." || cleanName == string(filepath.Separator) {
		cleanName = id
	}
	if strings.TrimSpace(contentType) == "" {
		if ext := filepath.Ext(cleanName); ext != "" {
			contentType = mime.TypeByExtension(ext)
		}
		if contentType == "" {
			contentType = "application/octet-stream"
		}
	}

	tmp, err := os.CreateTemp(s.dir, ".upload-*")
	if err != nil {
		return nil, fmt.Errorf("create temp upload file: %w", err)
	}
	tmpName := tmp.Name()
	cleanupTmp := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}

	limited := io.LimitReader(r, s.maxBytes+1)
	written, err := io.Copy(tmp, limited)
	if err != nil {
		cleanupTmp()
		return nil, fmt.Errorf("write upload file: %w", err)
	}
	if written > s.maxBytes {
		cleanupTmp()
		return nil, ErrFileTooLarge
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return nil, fmt.Errorf("close upload file: %w", err)
	}

	dst := filepath.Join(s.dir, id)
	if err := os.Rename(tmpName, dst); err != nil {
		_ = os.Remove(tmpName)
		return nil, fmt.Errorf("commit upload file: %w", err)
	}

	meta := &StoredFile{
		ID:          id,
		SessionID:   sessionID,
		Filename:    cleanName,
		ContentType: contentType,
		Size:        written,
		CreatedAt:   time.Now().UTC(),
	}

	s.mu.Lock()
	s.files[id] = meta
	if sessionID != "" {
		if s.bySession[sessionID] == nil {
			s.bySession[sessionID] = make(map[string]struct{})
		}
		s.bySession[sessionID][id] = struct{}{}
	}
	s.mu.Unlock()

	cp := *meta
	return &cp, nil
}

// Open opens a previously stored file for reading along with its metadata.
func (s *LocalFileStorage) Open(ctx context.Context, fileID string) (io.ReadCloser, *StoredFile, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	cleanID := filepath.Base(strings.TrimSpace(fileID))
	s.mu.RLock()
	meta, ok := s.files[cleanID]
	s.mu.RUnlock()
	if !ok {
		return nil, nil, ErrFileNotFound
	}
	f, err := os.Open(filepath.Join(s.dir, cleanID))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil, ErrFileNotFound
		}
		return nil, nil, err
	}
	cp := *meta
	return f, &cp, nil
}

// Delete removes one stored file by ID.
func (s *LocalFileStorage) Delete(_ context.Context, fileID string) error {
	cleanID := filepath.Base(strings.TrimSpace(fileID))
	s.mu.Lock()
	meta, ok := s.files[cleanID]
	if ok {
		delete(s.files, cleanID)
		if meta.SessionID != "" {
			delete(s.bySession[meta.SessionID], cleanID)
			if len(s.bySession[meta.SessionID]) == 0 {
				delete(s.bySession, meta.SessionID)
			}
		}
	}
	s.mu.Unlock()
	if !ok {
		return ErrFileNotFound
	}
	err := os.Remove(filepath.Join(s.dir, cleanID))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// DeleteSession removes all files uploaded under sessionID.
func (s *LocalFileStorage) DeleteSession(_ context.Context, sessionID string) error {
	s.mu.Lock()
	ids := s.bySession[sessionID]
	delete(s.bySession, sessionID)
	toDelete := make([]string, 0, len(ids))
	for id := range ids {
		delete(s.files, id)
		toDelete = append(toDelete, id)
	}
	s.mu.Unlock()

	var firstErr error
	for _, id := range toDelete {
		if err := os.Remove(filepath.Join(s.dir, id)); err != nil && !errors.Is(err, os.ErrNotExist) && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// HandleFileUploadHTTP parses a multipart/form-data ("file" field) or raw-body
// HTTP upload, persists it in storage, and writes a JSON response describing
// the stored file.
func HandleFileUploadHTTP(w http.ResponseWriter, r *http.Request, storage FileStorage, sessionID string, maxMemory int64) {
	if storage == nil {
		http.Error(w, "file uploads are disabled", http.StatusNotFound)
		return
	}
	if maxMemory <= 0 {
		maxMemory = 4 << 20
	}

	var reader io.Reader
	var filename, contentType string
	ct := r.Header.Get("Content-Type")
	if strings.HasPrefix(strings.ToLower(ct), "multipart/") {
		if err := r.ParseMultipartForm(maxMemory); err != nil {
			http.Error(w, fmt.Sprintf("invalid multipart form: %v", err), http.StatusBadRequest)
			return
		}
		file, hdr, err := r.FormFile("file")
		if err != nil {
			http.Error(w, fmt.Sprintf("missing multipart field 'file': %v", err), http.StatusBadRequest)
			return
		}
		defer func() { _ = file.Close() }()
		reader = file
		filename = hdr.Filename
		contentType = hdr.Header.Get("Content-Type")
	} else {
		reader = r.Body
		filename = r.Header.Get("X-Filename")
		contentType = ct
	}

	meta, err := storage.Save(r.Context(), sessionID, filename, contentType, reader)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, ErrFileTooLarge) {
			status = http.StatusRequestEntityTooLarge
		}
		http.Error(w, err.Error(), status)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"fileId":      meta.ID,
		"sessionId":   meta.SessionID,
		"filename":    meta.Filename,
		"contentType": meta.ContentType,
		"size":        meta.Size,
		"url":         "/files/" + meta.ID,
	})
}

func randomFileID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}
