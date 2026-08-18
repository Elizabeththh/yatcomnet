package console

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Elizabeththh/yatcomnet/internal/ycn"
)

var demoNodes = []string{"origin", "east", "central", "west"}

type event struct {
	Message string    `json:"message"`
	Time    time.Time `json:"time"`
}

type demoStatus struct {
	Phase    string   `json:"phase"`
	Error    string   `json:"error,omitempty"`
	Nodes    []string `json:"nodes"`
	Verified []string `json:"verified"`
	Events   []event  `json:"events"`
	Size     int64    `json:"size"`
}

type demoRun struct {
	cancel context.CancelFunc
	done   chan struct{}
	client *ycn.TrackerClient
	task   string
	status demoStatus
}

type Demo struct {
	ctx              context.Context
	size, sourceRate int64
	mu               sync.Mutex
	current          *demoRun
	closed           bool
}

func newDemo(ctx context.Context, size, rate int64) *Demo {
	return &Demo{ctx: ctx, size: size, sourceRate: rate}
}

func LiveDemo(ctx context.Context) *Demo { return newDemo(ctx, 24<<20, 1280<<10) }

func (d *Demo) view() (*ycn.TrackerClient, string, demoStatus) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.current == nil {
		return nil, "", demoStatus{Phase: "ready", Nodes: demoNodes, Size: d.size}
	}
	run := d.current
	status := run.status
	status.Verified = append([]string{}, status.Verified...)
	status.Events = append([]event{}, status.Events...)
	return run.client, run.task, status
}

func (d *Demo) start() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	last := d.current
	if last != nil && (last.status.Phase == "preparing" || last.status.Phase == "running") {
		return false
	}
	if d.closed || d.ctx.Err() != nil {
		return false
	}
	parent, cancel := context.WithCancel(d.ctx)
	run := &demoRun{cancel: cancel, done: make(chan struct{}),
		status: demoStatus{Phase: "preparing", Nodes: demoNodes, Size: d.size}}
	d.current = run
	go func() {
		defer close(run.done)
		if last != nil {
			last.cancel()
			<-last.done
		}
		dir, err := os.MkdirTemp("", "yatcomnet-live-")
		if err == nil {
			defer os.RemoveAll(dir)
			err = d.distribute(parent, run, dir)
		}
		d.mu.Lock()
		if err == nil {
			run.status.Phase = "complete"
			run.status.Events = append(run.status.Events, event{"全部接收文件的 SHA-256 校验通过", time.Now()})
		} else {
			run.status.Phase = "error"
			run.status.Error = err.Error()
		}
		d.mu.Unlock()
		<-parent.Done()
	}()
	return true
}

func (d *Demo) close() {
	d.mu.Lock()
	d.closed = true
	run := d.current
	d.mu.Unlock()
	if run != nil {
		run.cancel()
		<-run.done
	}
}

func (d *Demo) distribute(ctx context.Context, run *demoRun, dir string) error {
	authority := filepath.Join(dir, "ca")
	if err := ycn.InitNetwork(authority); err != nil {
		return err
	}
	ids := make(map[string]ycn.Identity)
	for _, name := range append([]string{"tracker"}, demoNodes...) {
		path := filepath.Join(dir, name)
		if err := ycn.IssueIdentity(authority, path, name, []string{"127.0.0.1"}); err != nil {
			return err
		}
		id, err := ycn.LoadIdentity(path)
		if err != nil {
			return err
		}
		ids[name] = id
	}
	tracker, err := ycn.StartTracker(ctx, ids["tracker"], "127.0.0.1:0", filepath.Join(dir, "tasks"))
	if err != nil {
		return err
	}
	clients := make(map[string]*ycn.TrackerClient)
	for _, name := range demoNodes {
		client, err := ycn.NewTrackerClient(tracker.URL, ids[name], "tracker")
		if err != nil {
			return err
		}
		clients[name] = client
	}
	source := filepath.Join(dir, "research-dataset.bin")
	file, err := os.Create(source)
	if err != nil {
		return err
	}
	_, copyErr := io.CopyN(file, rand.Reader, d.size)
	if err := errors.Join(copyErr, file.Close()); err != nil {
		return err
	}
	store := ycn.Store(filepath.Join(dir, "cache-origin"))
	piece := 256 << 10
	if d.size < 1<<20 {
		piece = 64 << 10
	}
	m, err := store.Import(ctx, source, piece)
	if err != nil {
		return err
	}
	if err := clients["origin"].Publish(ctx, m); err != nil {
		return err
	}
	if _, err := ycn.StartNode(ctx, ids["origin"], clients["origin"], m, store, "127.0.0.1:0", "127.0.0.1", d.sourceRate); err != nil {
		return err
	}
	d.mu.Lock()
	run.client, run.task, run.status.Phase = clients["origin"], m.ID, "running"
	run.status.Events = append(run.status.Events, event{"源节点已发布数据集，3 个接收端开始加入", time.Now()})
	d.mu.Unlock()

	fetch, stop := context.WithTimeout(ctx, 2*time.Minute)
	defer stop()
	done := make(chan error, len(demoNodes)-1)
	rates := []int64{2 << 20, 1280 << 10, 896 << 10}
	for index, name := range demoNodes[1:] {
		go func() {
			err := d.receive(ctx, fetch, run, dir, m, ids[name], clients[name], rates[index])
			done <- err
			if err != nil {
				stop()
			}
		}()
	}
	var first error
	for range demoNodes[1:] {
		if err := <-done; first == nil && err != nil {
			first = err
		}
	}
	return first
}

func (d *Demo) receive(ctx, fetch context.Context, run *demoRun, dir string, m ycn.Manifest, id ycn.Identity, client *ycn.TrackerClient, rate int64) error {
	name := id.Name
	store := ycn.Store(filepath.Join(dir, "cache-"+name))
	node, err := ycn.StartNode(ctx, id, client, m, store, "127.0.0.1:0", "127.0.0.1", rate)
	if err != nil {
		return err
	}
	_, err = node.Download(fetch, ycn.DownloadOptions{Adaptive: true, Peers: 4, Pipeline: 256, MaxBatch: 16})
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	if err := store.Assemble(fetch, m, filepath.Join(dir, name+".bin")); err != nil {
		return err
	}
	if err := node.Report(fetch); err != nil {
		return err
	}
	d.mu.Lock()
	run.status.Verified = append(run.status.Verified, name)
	run.status.Events = append(run.status.Events, event{name + " 已组装文件并通过 SHA-256 校验", time.Now()})
	d.mu.Unlock()
	return nil
}
