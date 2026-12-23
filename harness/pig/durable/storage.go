package durable

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	pigdurable "github.com/Pi-in-Go/PiG/durable"
	pigstorage "github.com/Pi-in-Go/PiG/durable/storage"
	pigjsonl "github.com/Pi-in-Go/PiG/durable/storage/jsonl"
	jsonlnode "github.com/Pi-in-Go/PiG/durable/storage/jsonl/node"
	sqlitenode "github.com/Pi-in-Go/PiG/durable/storage/sqlite/node"
)

// StorageKind selects the persistence engine backing a durable Backend.
type StorageKind string

const (
	// StorageSQLite stores conversations, tasks, signals, and checkpoints in a
	// pure-Go SQLite database (`modernc.org/sqlite`, zero CGO).
	StorageSQLite StorageKind = "sqlite"
	// StorageJSONL stores crash-recoverable append-only JSONL files in a directory.
	StorageJSONL StorageKind = "jsonl"
	// StorageMemory stores all state in memory (ideal for tests and ephemeral sessions).
	StorageMemory StorageKind = "memory"
)

func normalizeStorageKind(kind StorageKind) (StorageKind, error) {
	switch StorageKind(strings.ToLower(strings.TrimSpace(string(kind)))) {
	case "", StorageSQLite:
		return StorageSQLite, nil
	case StorageJSONL:
		return StorageJSONL, nil
	case StorageMemory:
		return StorageMemory, nil
	default:
		return "", fmt.Errorf("harness/pig/durable: unsupported storage kind %q (choose sqlite, jsonl, or memory)", kind)
	}
}

func openStorage(ctx context.Context, kind StorageKind, path string, readOnly bool) (pigdurable.Storage, error) {
	norm, err := normalizeStorageKind(kind)
	if err != nil {
		return nil, err
	}

	switch norm {
	case StorageMemory:
		return pigstorage.NewMemoryStorage(), nil

	case StorageJSONL:
		if strings.TrimSpace(path) == "" {
			return nil, fmt.Errorf("harness/pig/durable: StoragePath is required for jsonl storage")
		}
		if !readOnly {
			if err := os.MkdirAll(path, 0o700); err != nil {
				return nil, fmt.Errorf("create durable jsonl dir %q: %w", path, err)
			}
		}
		st, err := jsonlnode.OpenNodeJsonlStorage(ctx, path, pigjsonl.JsonlStorageOptions{
			ReadOnly: readOnly,
		})
		if err != nil {
			return nil, fmt.Errorf("open durable jsonl storage %q: %w", path, err)
		}
		return st, nil

	case StorageSQLite:
		if strings.TrimSpace(path) == "" {
			return nil, fmt.Errorf("harness/pig/durable: StoragePath is required for sqlite storage")
		}
		if !readOnly {
			if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
				return nil, fmt.Errorf("create durable sqlite dir for %q: %w", path, err)
			}
		}
		// Open SQLite with default WAL/migration handling even when the durable
		// Harness itself runs in ReadOnly viewer mode (HarnessOptions.ReadOnly
		// prevents all session writes and task scheduling; SQLite read-only
		// mode rejects WAL journal checks on freshly closed databases).
		st, err := sqlitenode.OpenNodeSqliteStorage(path, sqlitenode.NodeSqliteStorageOptions{})
		if err != nil {
			return nil, fmt.Errorf("open durable sqlite storage %q: %w", path, err)
		}
		return st, nil

	default:
		return nil, fmt.Errorf("harness/pig/durable: unsupported storage kind %q", norm)
	}
}
