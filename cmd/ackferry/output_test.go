package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/orivstelq/ackferry"
)

func TestStagedOutputPublishesMatchedManifest(t *testing.T) {
	path := filepath.Join(t.TempDir(), "new-output")
	output := &stagedOutput{path: path}
	writers, finalize, err := output.sinks(2)
	if err != nil {
		t.Fatal(err)
	}
	source := [][]byte{[]byte("example bytes"), {}}
	var streams []ackferry.StreamStats
	for i, payload := range source {
		if _, err := writers[i].Write(payload); err != nil {
			t.Fatal(err)
		}
		streams = append(streams, ackferry.StreamStats{
			Bytes: uint64(len(payload)), SHA256: fmt.Sprintf("%x", sha256.Sum256(payload)),
		})
	}
	assertMissing(t, filepath.Join(path, "manifest.json"))
	if err := finalize(streams); err != nil {
		t.Fatal(err)
	}
	if err := output.cleanup(); err != nil {
		t.Fatal(err)
	}
	type manifestEntry struct {
		File string
		ackferry.StreamStats
	}
	var entries []manifestEntry
	manifest, err := os.ReadFile(filepath.Join(path, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(manifest, &entries); err != nil || len(entries) != len(source) {
		t.Fatalf("bad manifest: %s (%v)", manifest, err)
	}
	for i, entry := range entries {
		base := fmt.Sprintf("stream-%02d.bin", i+1)
		payload, err := os.ReadFile(filepath.Join(path, base))
		if err != nil || !bytes.Equal(payload, source[i]) || entry.File != base || entry.StreamStats != streams[i] {
			t.Fatalf("stream %d output mismatch (%v)", i+1, err)
		}
		assertMissing(t, filepath.Join(path, fmt.Sprintf("stream-%02d.part", i+1)))
	}
}

func TestStagedOutputPreservesOtherFiles(t *testing.T) {
	path := filepath.Join(t.TempDir(), "output")
	output := &stagedOutput{path: path}
	_, finalize, err := output.sinks(1)
	if err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(path, "stream-01.bin")
	if err := os.WriteFile(other, []byte("preserve"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := finalize([]ackferry.StreamStats{{}}); !errors.Is(err, os.ErrExist) {
		t.Fatalf("expected no-replace failure: %v", err)
	}
	// The directory contains someone else's file, so removing the directory fails.
	if err := output.cleanup(); err == nil {
		t.Fatal("nonempty destination was removed")
	}
	actual, err := os.ReadFile(other)
	if err != nil || string(actual) != "preserve" {
		t.Fatalf("existing file changed: %q (%v)", actual, err)
	}
	assertMissing(t, filepath.Join(path, "stream-01.part"))
	assertMissing(t, filepath.Join(path, "manifest.json"))
}

func TestStagedOutputRollbackAndMovedDirectory(t *testing.T) {
	parent := t.TempDir()
	path := filepath.Join(parent, "output")
	output := &stagedOutput{path: path}
	if _, _, err := output.sinks(1); err != nil {
		t.Fatal(err)
	}
	if err := output.cleanup(); err != nil {
		t.Fatal(err)
	}
	assertMissing(t, path)
	output = &stagedOutput{path: path}
	_, finalize, err := output.sinks(1)
	if err != nil {
		t.Fatal(err)
	}
	moved := filepath.Join(parent, "moved")
	if err := os.Rename(path, moved); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	if err := finalize([]ackferry.StreamStats{{}}); err == nil {
		t.Fatal("finalizer accepted a replacement destination")
	}
	if err := output.cleanup(); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(path); err != nil || !info.IsDir() {
		t.Fatalf("replacement directory changed: %v", err)
	}
	assertMissing(t, filepath.Join(moved, "stream-01.part"))
}

func assertMissing(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("%s: expected missing path, got %v", path, err)
	}
}
