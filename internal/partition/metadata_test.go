//go:build linux

package partition

import (
	"os"
	"path/filepath"
	"testing"
)

func TestKeyRouting(t *testing.T) {
	// FNV-1a("hello") = 0x4f9f2cab.
	if got := Key([]byte("hello"), 16); got != 11 {
		t.Fatalf("partition=%d, want 11", got)
	}
	binary := []byte{0, 255, 0, 1}
	for i := 0; i < 100; i++ {
		if Key(binary, 7) != Key(binary, 7) || Key(binary, 7) >= 7 {
			t.Fatal("unstable key routing")
		}
	}
	if DLQScope("orders", 0) != "orders" || DLQScope("orders", 1) == DLQScope("orders", 2) {
		t.Fatal("incorrect DLQ scope")
	}
}

func TestPartitionManifest(t *testing.T) {
	root := t.TempDir()
	count, legacy, err := Load(root)
	if err != nil || count != 1 || !legacy {
		t.Fatal(count, legacy, err)
	}
	if err := Save(root, 3); err != nil {
		t.Fatal(err)
	}
	count, legacy, err = Load(root)
	if err != nil || legacy || count != 3 {
		t.Fatal(count, legacy, err)
	}
	for id := uint32(1); id < 3; id++ {
		if err := os.MkdirAll(Dir(root, id), 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err := ValidateLayout(root, 3); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(Dir(root, 2)); err != nil {
		t.Fatal(err)
	}
	if err := ValidateLayout(root, 3); err == nil {
		t.Fatal("missing partition accepted")
	}
	path := filepath.Join(root, "partitions.meta")
	if err := os.WriteFile(path, []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Load(root); err == nil {
		t.Fatal("corrupt manifest accepted")
	}
}
