package ycn

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPrivateKuboBitswap(t *testing.T) {
	if os.Getenv("YATCOMNET_KUBO_TEST") != "1" {
		t.Skip("set YATCOMNET_KUBO_TEST=1 with Kubo in PATH")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 75*time.Second)
	defer cancel()
	dir := t.TempDir()
	for _, name := range []string{"authority", "outsiders"} {
		if err := InitNetwork(filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
	makeRepo := func(name, authority string) (Kubo, string) {
		t.Helper()
		repo := Kubo{Repo: filepath.Join(dir, name)}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port := ln.Addr().(*net.TCPAddr).Port
		ln.Close()
		if err := repo.Init(ctx, filepath.Join(dir, authority, "swarm.key"), "127.0.0.1", port); err != nil {
			t.Fatal(err)
		}
		daemonCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- repo.Daemon(daemonCtx, io.Discard) }()
		t.Cleanup(func() { stop(); <-done })
		for ctx.Err() == nil {
			select {
			case err := <-done:
				done <- err
				t.Fatal("Kubo exited:", err)
			default:
			}
			if _, err := os.Stat(filepath.Join(repo.Repo, "api")); err == nil {
				if data, err := repo.ID(ctx); err == nil {
					var id struct{ Addresses []string }
					if err := json.Unmarshal(data, &id); err != nil {
						t.Fatal(err)
					}
					for _, addr := range id.Addresses {
						if strings.HasPrefix(addr, "/ip4/127.0.0.1/tcp/") {
							return repo, addr
						}
					}
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatal("Kubo did not become ready")
		return repo, ""
	}
	east, addr := makeRepo("east", "authority")
	west, _ := makeRepo("west", "authority")
	outsider, _ := makeRepo("wrong", "outsiders")
	badCtx, stop := context.WithTimeout(ctx, 5*time.Second)
	err := outsider.Connect(badCtx, addr)
	stop()
	if err == nil {
		t.Fatal("unexpected cross-key Kubo connection")
	}
	if err := west.Connect(ctx, addr); err != nil {
		t.Fatal(err)
	}
	content := bytes.Repeat([]byte("data from the private swarm"), 25000)
	input := filepath.Join(dir, "dataset")
	if err := os.WriteFile(input, content, 0600); err != nil {
		t.Fatal(err)
	}
	store := Store(filepath.Join(dir, "cache"))
	m, err := store.Import(ctx, input, MinPiece)
	if err != nil {
		t.Fatal(err)
	}
	cid, err := east.Add(ctx, store, m)
	if err != nil {
		t.Fatal(err)
	}
	m.SetCID(cid)
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	output := filepath.Join(dir, "restored")
	if err := west.Restore(ctx, m, output); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(output)
	if err != nil || !bytes.Equal(content, got) {
		t.Fatal("unexpected restored bytes", err)
	}
}

func TestRejectPublicKuboConfiguration(t *testing.T) {
	dir := t.TempDir()
	ca := filepath.Join(dir, "ca")
	if err := InitNetwork(ca); err != nil {
		t.Fatal(err)
	}
	k := Kubo{Repo: filepath.Join(dir, "repo")}
	if err := os.Mkdir(k.Repo, 0700); err != nil {
		t.Fatal(err)
	}
	key, err := os.ReadFile(filepath.Join(ca, "swarm.key"))
	if err != nil {
		t.Fatal(err)
	}
	if err := writeExclusive(k.Repo, "swarm.key", key); err != nil {
		t.Fatal(err)
	}
	config := []byte(`{"Addresses":{"API":"/ip4/127.0.0.1/tcp/5001"},"Routing":{"Type":"auto"}}`)
	if err := writeExclusive(k.Repo, "config", config); err != nil {
		t.Fatal(err)
	}
	if err := writeExclusive(k.Repo, "api", []byte("/ip4/127.0.0.1/tcp/5001")); err != nil {
		t.Fatal(err)
	}
	if err := k.checkPrivate(true); err == nil {
		t.Fatal("accepted a public Kubo repository")
	}
}
