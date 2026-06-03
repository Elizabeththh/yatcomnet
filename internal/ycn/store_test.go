package ycn

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestContentStore(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	data := append(bytes.Repeat([]byte{7}, 2*MinPiece), 9)
	input := filepath.Join(dir, "input")
	if err := os.WriteFile(input, data, 0600); err != nil {
		t.Fatal(err)
	}
	store := Store(filepath.Join(dir, "cache"))
	m, err := store.Import(ctx, input, MinPiece)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	if len(m.Pieces) != 3 || m.Pieces[0] != m.Pieces[1] || m.PieceLength(2) != 1 {
		t.Fatalf("unexpected manifest: %+v", m)
	}
	path := filepath.Join(dir, "output")
	if err := store.Assemble(ctx, m, path); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatal("reconstructed bytes differ", err)
	}
	if err := os.WriteFile(store.path(m.Pieces[0]), []byte{0}, 0600); err != nil {
		t.Fatal(err)
	}
	if store.Has(m.Pieces[0], MinPiece) || store.Assemble(ctx, m, path) == nil {
		t.Fatal("corrupt piece accepted")
	}
}
