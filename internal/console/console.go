package console

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"embed"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Elizabeththh/yatcomnet/internal/ycn"
)

//go:embed web/*
var web embed.FS

type PeerView struct {
	Name          string           `json:"name"`
	VerifiedBytes int64            `json:"verified_bytes"`
	Uploaded      int64            `json:"uploaded_bytes"`
	Downloaded    int64            `json:"downloaded_bytes"`
	Sources       map[string]int64 `json:"sources,omitempty"`
	Coverage      []int            `json:"coverage"`
}

type TaskView struct {
	ycn.Task
	SHA256    string `json:"sha256"`
	Pieces    int    `json:"pieces"`
	PieceSize int    `json:"piece_size"`
}

type View struct {
	Tasks []ycn.Task  `json:"tasks"`
	Task  *TaskView   `json:"task"`
	Peers []PeerView  `json:"peers"`
	Demo  *demoStatus `json:"demo,omitempty"`
}

type Console struct {
	client     *ycn.TrackerClient
	demo       *Demo
	benchmarks []Benchmark
	mu         sync.Mutex
	cached     ycn.Manifest
}

func New(client *ycn.TrackerClient, demo *Demo, benchmarks []Benchmark) *Console {
	if benchmarks == nil {
		benchmarks = []Benchmark{}
	}
	return &Console{client: client, demo: demo, benchmarks: benchmarks}
}

func (c *Console) manifest(ctx context.Context, client *ycn.TrackerClient, id string) (ycn.Manifest, error) {
	c.mu.Lock()
	cached := c.cached
	c.mu.Unlock()
	if id == cached.ID && id != "" {
		return cached, nil
	}
	m, err := client.Manifest(ctx, id)
	if err == nil {
		c.mu.Lock()
		c.cached = m
		c.mu.Unlock()
	}
	return m, err
}

func (c *Console) load(ctx context.Context, selected string) (View, error) {
	if c.demo == nil {
		return c.loadView(ctx, c.client, selected, nil)
	}
	for range 2 {
		client, task, status := c.demo.view()
		view, err := c.loadView(ctx, client, task, &status)
		current, _, _ := c.demo.view()
		if current == client {
			return view, err
		}
	}
	_, _, status := c.demo.view()
	return c.loadView(ctx, nil, "", &status)
}

func (c *Console) loadView(ctx context.Context, client *ycn.TrackerClient, selected string, status *demoStatus) (View, error) {
	view := View{Tasks: []ycn.Task{}, Peers: []PeerView{}, Demo: status}
	if client == nil {
		return view, nil
	}
	tasks, err := client.Tasks(ctx)
	if err != nil {
		return view, err
	}
	view.Tasks = tasks
	if len(tasks) == 0 {
		return view, nil
	}
	if !slices.ContainsFunc(tasks, func(task ycn.Task) bool { return task.ID == selected }) {
		selected = tasks[0].ID
	}
	m, err := c.manifest(ctx, client, selected)
	if err != nil {
		return view, err
	}
	view.Task = &TaskView{Task: ycn.Task{ID: m.ID, Name: m.Name, Size: m.Size, CID: m.CID}, SHA256: m.SHA256, Pieces: len(m.Pieces), PieceSize: m.PieceSize}
	peers, err := client.Peers(ctx, m.ID)
	if err != nil {
		return view, err
	}
	for _, p := range peers {
		_, size := p.Progress(m)
		view.Peers = append(view.Peers, PeerView{p.Name, size, p.Uploaded, p.Downloaded, p.Sources, p.Coverage(m, 48)})
	}
	return view, nil
}

type Benchmark struct {
	Mode           string  `json:"mode"`
	Nodes          int     `json:"nodes"`
	RTT            float64 `json:"rtt_ms"`
	Seconds        float64 `json:"seconds"`
	SourceFraction float64 `json:"source_fraction"`
}

func LoadBenchmark(path string) ([]Benchmark, error) {
	if path == "" {
		return nil, nil
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	rows, err := csv.NewReader(file).ReadAll()
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, errors.New("benchmark CSV is empty")
	}
	col := make(map[string]int)
	for i, field := range rows[0] {
		col[field] = i
	}
	for _, field := range []string{"mode", "nodes", "rtt_ms", "makespan_seconds", "source_payload_fraction"} {
		if _, ok := col[field]; !ok {
			return nil, fmt.Errorf("benchmark CSV is missing %q", field)
		}
	}
	out := make([]Benchmark, 0, len(rows)-1)
	for index, row := range rows[1:] {
		nodes, a := strconv.Atoi(row[col["nodes"]])
		rtt, b := strconv.ParseFloat(row[col["rtt_ms"]], 64)
		seconds, c := strconv.ParseFloat(row[col["makespan_seconds"]], 64)
		fraction, d := strconv.ParseFloat(row[col["source_payload_fraction"]], 64)
		if err := errors.Join(a, b, c, d); err != nil {
			return nil, fmt.Errorf("benchmark CSV row %d: %w", index+2, err)
		}
		for _, value := range []float64{rtt, seconds, fraction} {
			if math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
				return nil, fmt.Errorf("benchmark CSV row %d has an invalid measurement", index+2)
			}
		}
		out = append(out, Benchmark{row[col["mode"]], nodes, rtt, seconds, fraction})
	}
	return out, nil
}

func respond(w http.ResponseWriter, data any, status int) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

func (c *Console) handler(access string) http.Handler {
	mux := http.NewServeMux()
	assets, _ := fs.Sub(web, "web")
	mux.Handle("GET /", http.FileServerFS(assets))
	mux.HandleFunc("GET /api/view", func(w http.ResponseWriter, r *http.Request) {
		provided, bearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if c.client != nil && (access == "" || !bearer || subtle.ConstantTimeCompare([]byte(provided), []byte(access)) != 1) {
			respond(w, map[string]string{"error": "请打开控制台启动时在终端显示的完整访问地址。"}, http.StatusUnauthorized)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
		defer cancel()
		view, err := c.load(ctx, r.URL.Query().Get("task"))
		if err != nil {
			respond(w, map[string]string{"error": err.Error()}, http.StatusBadGateway)
			return
		}
		respond(w, view, http.StatusOK)
	})
	mux.HandleFunc("GET /api/benchmark", func(w http.ResponseWriter, r *http.Request) {
		respond(w, c.benchmarks, http.StatusOK)
	})
	mux.HandleFunc("POST /api/demo/start", func(w http.ResponseWriter, r *http.Request) {
		if c.demo == nil {
			http.NotFound(w, r)
			return
		}
		origin := r.Header.Get("Origin")
		if r.Header.Get("X-YatComNet-Demo") != "1" || (origin != "" && origin != "http://"+r.Host) {
			http.Error(w, "same-origin demo request required", http.StatusForbidden)
			return
		}
		if !c.demo.start() {
			http.Error(w, "demo already in progress", http.StatusConflict)
			return
		}
		respond(w, map[string]string{"phase": "preparing"}, http.StatusAccepted)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host, _, err := net.SplitHostPort(r.Host)
		if err != nil {
			host = r.Host
		}
		ip := net.ParseIP(strings.Trim(host, "[]"))
		if host != "localhost" && (ip == nil || !ip.IsLoopback()) {
			http.Error(w, "dashboard is local only", http.StatusForbidden)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'self'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'")
		mux.ServeHTTP(w, r)
	})
}

func (c *Console) Serve(ctx context.Context, address string, ready func(string)) error {
	host, _, err := net.SplitHostPort(address)
	ip := net.ParseIP(host)
	if err != nil || ip == nil || !ip.IsLoopback() {
		return errors.New("dashboard must bind a loopback IP address")
	}
	var access string
	if c.client != nil {
		var key [24]byte
		if _, err := rand.Read(key[:]); err != nil {
			return err
		}
		access = hex.EncodeToString(key[:])
	}
	ln, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	if c.demo != nil {
		defer c.demo.close()
	}
	server := &http.Server{Handler: c.handler(access), ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 8 * time.Second}
	defer server.Close()
	done := make(chan error, 1)
	go func() { done <- server.Serve(ln) }()
	url := fmt.Sprintf("http://%s", ln.Addr())
	if access != "" {
		url += "/#access=" + access
	}
	ready(url)
	select {
	case <-ctx.Done():
		server.Close()
		<-done
		return nil
	case err := <-done:
		return err
	}
}
