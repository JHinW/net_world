package logging

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRotateWriterRotatesAndAppends(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "bridge.log")
	w, err := NewRotateWriter(path, 64, 2)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 6; i++ {
		if _, err := w.Write([]byte(strings.Repeat("x", 40) + "\n")); err != nil {
			t.Fatal(err)
		}
	}
	w.Close()

	if _, err := os.Stat(path + ".1"); err != nil {
		t.Fatalf("expected rotated .1: %v", err)
	}
	if _, err := os.Stat(path + ".2"); err != nil {
		t.Fatalf("expected rotated .2: %v", err)
	}
	if _, err := os.Stat(path + ".3"); !os.IsNotExist(err) {
		t.Fatalf("backups=2 must not keep .3")
	}

	w2, err := NewRotateWriter(path, 64, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()
	if _, err := w2.Write([]byte("after-reopen\n")); err != nil {
		t.Fatal(err)
	}
	w2.Close()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "after-reopen") {
		t.Fatal("append after reopen lost")
	}
}

func TestRotateWriterZeroBackupsTruncates(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "b.log")
	w, err := NewRotateWriter(path, 16, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, err := w.Write([]byte(strings.Repeat("y", 40))); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path + ".1"); !os.IsNotExist(err) {
		t.Fatal("backups=0 must not create .1")
	}
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if st.Size() > 40 {
		t.Fatalf("expected truncation, size=%d", st.Size())
	}
}
