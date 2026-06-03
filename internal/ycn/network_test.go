package ycn

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestPrivateMultisourceRecovery(t *testing.T) {
	dir := t.TempDir()
	authority := filepath.Join(dir, "net")
	if err := InitNetwork(authority); err != nil {
		t.Fatal(err)
	}
	makeIdentity := func(name string) Identity {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := IssueIdentity(authority, path, name, []string{"127.0.0.1"}); err != nil {
			t.Fatal(err)
		}
		id, err := LoadIdentity(path)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	trackerID := makeIdentity("tracker")
	tracker, err := StartTracker(ctx, trackerID, "127.0.0.1:0", filepath.Join(dir, "tasks"))
	if err != nil {
		t.Fatal(err)
	}
	source := Store(filepath.Join(dir, "source"))
	input := filepath.Join(dir, "payload")
	data := bytes.Repeat([]byte{1}, MinPiece)
	data = append(data, bytes.Repeat([]byte{2}, MinPiece)...)
	data = append(data, bytes.Repeat([]byte{3}, MinPiece)...)
	if err := os.WriteFile(input, data, 0600); err != nil {
		t.Fatal(err)
	}
	m, err := source.Import(ctx, input, MinPiece)
	if err != nil {
		t.Fatal(err)
	}
	for i, name := range []string{"east", "west"} {
		id := makeIdentity(name)
		client, err := NewTrackerClient(tracker.URL, id, "tracker")
		if err != nil {
			t.Fatal(err)
		}
		if err := client.Publish(ctx, m); err != nil {
			t.Fatal(err)
		}
		store := Store(filepath.Join(dir, name, "pieces"))
		if err := store.Put(m.Pieces[i], data[i*MinPiece:(i+1)*MinPiece]); err != nil {
			t.Fatal(err)
		}
		if _, err := StartNode(ctx, id, client, m, store, "127.0.0.1:0", "127.0.0.1", 0); err != nil {
			t.Fatal(err)
		}
	}
	id := makeIdentity("receiver")
	client, err := NewTrackerClient(tracker.URL, id, "tracker")
	if err != nil {
		t.Fatal(err)
	}
	store := Store(filepath.Join(dir, "receiver", "pieces"))
	if err := store.Put(m.Pieces[2], data[2*MinPiece:]); err != nil {
		t.Fatal(err)
	}
	node, err := StartNode(ctx, id, client, m, store, "127.0.0.1:0", "127.0.0.1", 0)
	if err != nil {
		t.Fatal(err)
	}
	stats, err := node.Download(ctx, DownloadOptions{Adaptive: true, Peers: 3, Pipeline: 8, MaxBatch: 8})
	if err != nil {
		t.Fatal(err)
	}
	if stats.Downloaded != 2*MinPiece || len(stats.Sources) != 2 {
		t.Fatalf("expected cached piece plus two sources, got %+v", stats)
	}
	if err := store.Assemble(ctx, m, filepath.Join(dir, "output")); err != nil {
		t.Fatal(err)
	}
}

func TestAdaptiveBatch(t *testing.T) {
	slow := batchSize(true, MinPiece, 16, float64(MinPiece))
	fast := batchSize(true, MinPiece, 16, float64(128*MinPiece))
	if slow != 1 || fast <= slow || fast > 16 || batchSize(false, MinPiece, 16, 1e8) != 1 {
		t.Fatalf("unexpected slow and fast batches: %d, %d", slow, fast)
	}
}

func TestFixedMultiPieceBatch(t *testing.T) {
	options := DownloadOptions{FixedBatch: 4, MaxBatch: 16}
	for _, rate := range []float64{0, 1e8} {
		if got := options.batchSize(1<<20, rate); got != 4 {
			t.Fatalf("fixed batch at %.0f bytes/s: got %d, want 4", rate, got)
		}
	}
	if got := options.batchSize(8<<20, 1e8); got != 2 {
		t.Fatalf("fixed batch must respect the 16 MiB ceiling, got %d", got)
	}
}

func TestInterruptedDownloadResumesFromReplacement(t *testing.T) {
	dir := t.TempDir()
	ca := filepath.Join(dir, "ca")
	if err := InitNetwork(ca); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	identity := func(name string) Identity {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := IssueIdentity(ca, path, name, []string{"127.0.0.1"}); err != nil {
			t.Fatal(err)
		}
		id, err := LoadIdentity(path)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	trackerID := identity("tracker")
	tracker, err := StartTracker(ctx, trackerID, "127.0.0.1:0", filepath.Join(dir, "tracker-data"))
	if err != nil {
		t.Fatal(err)
	}
	start := func(ctx context.Context, id Identity, m Manifest, s Store, limit int64) *Node {
		t.Helper()
		client, err := NewTrackerClient(tracker.URL, id, "tracker")
		if err != nil {
			t.Fatal(err)
		}
		node, err := StartNode(ctx, id, client, m, s, "127.0.0.1:0", "127.0.0.1", limit)
		if err != nil {
			t.Fatal(err)
		}
		return node
	}
	originID := identity("origin")
	replacementID := identity("replacement")
	receiverID := identity("receiver")
	input := filepath.Join(dir, "input")
	var data []byte
	for i := range 48 {
		data = append(data, bytes.Repeat([]byte{byte(i)}, MinPiece)...)
	}
	if err := os.WriteFile(input, data, 0600); err != nil {
		t.Fatal(err)
	}
	originStore := Store(filepath.Join(dir, "origin-cache"))
	receiverStore := Store(filepath.Join(dir, "receiver-cache"))
	m, err := originStore.Import(ctx, input, MinPiece)
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewTrackerClient(tracker.URL, originID, "tracker")
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Publish(ctx, m); err != nil {
		t.Fatal(err)
	}
	originCtx, stopOrigin := context.WithCancel(ctx)
	defer stopOrigin()
	start(originCtx, originID, m, originStore, 16*MinPiece)
	receiverCtx, stopReceiver := context.WithCancel(ctx)
	defer stopReceiver()
	node := start(receiverCtx, receiverID, m, receiverStore, 0)
	options := DownloadOptions{Adaptive: true, Peers: 3, Pipeline: 16, MaxBatch: 16}
	ended := make(chan error, 1)
	go func() { _, err := node.Download(receiverCtx, options); ended <- err }()
	for node.downloaded.Load() < 2*MinPiece && ctx.Err() == nil {
		time.Sleep(10 * time.Millisecond)
	}
	stopOrigin()
	stopReceiver()
	if err := <-ended; err == nil {
		t.Fatal("interrupted job reported success")
	}
	start(ctx, replacementID, m, originStore, 0)
	resumed := start(ctx, receiverID, m, receiverStore, 0)
	stats, err := resumed.Download(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Cached < 2*MinPiece || stats.Sources["replacement"] == 0 ||
		stats.Cached+stats.Downloaded != m.Size {
		t.Fatalf("unexpected recovery stats: %+v", stats)
	}
	if err := receiverStore.Assemble(ctx, m, filepath.Join(dir, "output")); err != nil {
		t.Fatal(err)
	}
}

func TestTrackerRejectsNonmember(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	makeIdentity := func(network, name string) Identity {
		t.Helper()
		dir := t.TempDir()
		ca := filepath.Join(dir, network)
		out := filepath.Join(dir, name)
		if err := InitNetwork(ca); err != nil {
			t.Fatal(err)
		}
		if err := IssueIdentity(ca, out, name, []string{"127.0.0.1"}); err != nil {
			t.Fatal(err)
		}
		id, err := LoadIdentity(out)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	trackerID := makeIdentity("inside", "tracker")
	tracker, err := StartTracker(ctx, trackerID, "127.0.0.1:0", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	outsider := makeIdentity("outside", "outsider")
	outsider.roots = trackerID.roots
	client, err := NewTrackerClient(tracker.URL, outsider, "tracker")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Tasks(ctx); err == nil {
		t.Fatal("Tracker accepted a foreign certificate")
	}
}

func TestDuplicatePiecesDownloadedOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dir := t.TempDir()
	ca := filepath.Join(dir, "ca")
	if err := InitNetwork(ca); err != nil {
		t.Fatal(err)
	}
	issue := func(name string) Identity {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := IssueIdentity(ca, path, name, []string{"127.0.0.1"}); err != nil {
			t.Fatal(err)
		}
		id, err := LoadIdentity(path)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	tracker, err := StartTracker(ctx, issue("tracker"), "127.0.0.1:0", filepath.Join(dir, "tasks"))
	if err != nil {
		t.Fatal(err)
	}
	origin, receiver := issue("origin"), issue("receiver")
	originClient, err := NewTrackerClient(tracker.URL, origin, "tracker")
	if err != nil {
		t.Fatal(err)
	}
	receiverClient, err := NewTrackerClient(tracker.URL, receiver, "tracker")
	if err != nil {
		t.Fatal(err)
	}
	input := filepath.Join(dir, "input")
	content := bytes.Repeat([]byte{42}, 4*MinPiece)
	if err := os.WriteFile(input, content, 0600); err != nil {
		t.Fatal(err)
	}
	originStore := Store(filepath.Join(dir, "origin-cache"))
	m, err := originStore.Import(ctx, input, MinPiece)
	if err != nil {
		t.Fatal(err)
	}
	if err := originClient.Publish(ctx, m); err != nil {
		t.Fatal(err)
	}
	if _, err := StartNode(ctx, origin, originClient, m, originStore, "127.0.0.1:0", "127.0.0.1", 0); err != nil {
		t.Fatal(err)
	}
	store := Store(filepath.Join(dir, "receiver-cache"))
	node, err := StartNode(ctx, receiver, receiverClient, m, store, "127.0.0.1:0", "127.0.0.1", 0)
	if err != nil {
		t.Fatal(err)
	}
	stats, err := node.Download(ctx, DownloadOptions{Peers: 1, Pipeline: 4, MaxBatch: 4, Adaptive: true})
	if err != nil {
		t.Fatal(err)
	}
	if stats.Downloaded != MinPiece {
		t.Fatalf("expected a single transfer of the repeated piece, got %+v", stats)
	}
	if err := store.Assemble(ctx, m, filepath.Join(dir, "output")); err != nil {
		t.Fatal(err)
	}
}

func TestManifestPersistsAcrossTrackerRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dir := t.TempDir()
	ca := filepath.Join(dir, "ca")
	if err := InitNetwork(ca); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "tracker")
	if err := IssueIdentity(ca, out, "tracker", []string{"127.0.0.1"}); err != nil {
		t.Fatal(err)
	}
	if err := IssueIdentity(ca, filepath.Join(dir, "duplicate"), "tracker", []string{"127.0.0.1"}); err == nil {
		t.Fatal("duplicate member name was issued")
	}
	id, err := LoadIdentity(out)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "tasks")
	start := func(ctx context.Context) *TrackerClient {
		t.Helper()
		tracker, err := StartTracker(ctx, id, "127.0.0.1:0", path)
		if err != nil {
			t.Fatal(err)
		}
		client, err := NewTrackerClient(tracker.URL, id, "tracker")
		if err != nil {
			t.Fatal(err)
		}
		return client
	}
	firstCtx, stop := context.WithCancel(ctx)
	defer stop()
	first := start(firstCtx)
	empty := filepath.Join(dir, "empty")
	if err := os.WriteFile(empty, nil, 0600); err != nil {
		t.Fatal(err)
	}
	store := Store(filepath.Join(dir, "cache"))
	m, err := store.Import(ctx, empty, MinPiece)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Publish(ctx, m); err != nil {
		t.Fatal(err)
	}
	stop()
	second := start(ctx)
	persisted, err := second.Manifest(ctx, m.ID)
	if err != nil || persisted.ID != m.ID || persisted.Size != 0 {
		t.Fatal(persisted, err)
	}
}
