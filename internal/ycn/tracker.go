package ycn

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"time"
)

const (
	heartbeat     = time.Second
	leaseTTL      = 6 * time.Second
	manifestLimit = 48 << 20
)

type Peer struct {
	Name       string           `json:"name"`
	Address    string           `json:"address"`
	Pieces     []byte           `json:"pieces"`
	Downloaded int64            `json:"downloaded_bytes"`
	Uploaded   int64            `json:"uploaded_bytes"`
	Sources    map[string]int64 `json:"sources,omitempty"`
	Updated    time.Time        `json:"updated"`
}

func hasBit(bits []byte, i int) bool { return bits[i/8]&(0x80>>(i%8)) != 0 }
func setBit(bits []byte, i int)      { bits[i/8] |= 0x80 >> (i % 8) }
func clearBit(bits []byte, i int)    { bits[i/8] &^= 0x80 >> (i % 8) }

type Task struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Size int64  `json:"size"`
	CID  string `json:"cid,omitempty"`
}

type tracker struct {
	mu     sync.Mutex
	path   string
	tasks  map[string]Manifest
	leases map[string]map[string]Peer
}

type Tracker struct{ URL string }

func StartTracker(ctx context.Context, id Identity, address, path string) (Tracker, error) {
	if err := os.MkdirAll(path, 0700); err != nil {
		return Tracker{}, err
	}
	t := &tracker{path: path, tasks: make(map[string]Manifest), leases: make(map[string]map[string]Peer)}
	files, err := os.ReadDir(path)
	if err != nil {
		return Tracker{}, err
	}
	for _, f := range files {
		if filepath.Ext(f.Name()) != ".json" {
			continue
		}
		data, err := read(path, f.Name())
		if err != nil {
			return Tracker{}, err
		}
		var m Manifest
		if json.Unmarshal(data, &m) != nil || m.Validate() != nil || f.Name() != m.ID+".json" {
			return Tracker{}, fmt.Errorf("invalid persisted manifest %s", f.Name())
		}
		t.tasks[m.ID] = m
	}
	server := &http.Server{Handler: t.routes(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 30 * time.Second,
		IdleTimeout: 30 * time.Second, TLSConfig: id.serverTLS()}
	ln, err := net.Listen("tcp", address)
	if err != nil {
		return Tracker{}, err
	}
	go server.Serve(tls.NewListener(ln, server.TLSConfig))
	go func() {
		<-ctx.Done()
		server.Close()
	}()
	return Tracker{URL: "https://" + ln.Addr().String()}, nil
}

func jsonResponse(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

func decodeRequest(w http.ResponseWriter, r *http.Request, value any, limit int64) error {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return err
	}
	if decoder.Decode(new(any)) != io.EOF {
		return errors.New("unexpected data after JSON")
	}
	return nil
}

func (t *tracker) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /tasks", func(w http.ResponseWriter, r *http.Request) {
		t.mu.Lock()
		items := make([]Task, 0, len(t.tasks))
		for _, m := range t.tasks {
			items = append(items, Task{m.ID, m.Name, m.Size, m.CID})
		}
		t.mu.Unlock()
		sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
		jsonResponse(w, items)
	})
	mux.HandleFunc("POST /tasks", func(w http.ResponseWriter, r *http.Request) {
		var m Manifest
		if decodeRequest(w, r, &m, manifestLimit) != nil || m.Validate() != nil {
			http.Error(w, "invalid manifest", http.StatusBadRequest)
			return
		}
		t.mu.Lock()
		defer t.mu.Unlock()
		if _, ok := t.tasks[m.ID]; !ok {
			if err := atomicFile(filepath.Join(t.path, m.ID+".json"), func(w io.Writer) error {
				return json.NewEncoder(w).Encode(m)
			}); err != nil {
				http.Error(w, "could not persist manifest", http.StatusInternalServerError)
				return
			}
			t.tasks[m.ID] = m
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /tasks/{id}", func(w http.ResponseWriter, r *http.Request) {
		t.mu.Lock()
		m, ok := t.tasks[r.PathValue("id")]
		t.mu.Unlock()
		if !ok {
			http.NotFound(w, r)
			return
		}
		jsonResponse(w, m)
	})
	mux.HandleFunc("GET /tasks/{id}/peers", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		t.mu.Lock()
		_, ok := t.tasks[id]
		now := time.Now()
		peers := make([]Peer, 0, len(t.leases[id]))
		for name, peer := range t.leases[id] {
			if now.Sub(peer.Updated) > leaseTTL {
				delete(t.leases[id], name)
				continue
			}
			peers = append(peers, peer)
		}
		t.mu.Unlock()
		if !ok {
			http.NotFound(w, r)
			return
		}
		sort.Slice(peers, func(i, j int) bool { return peers[i].Name < peers[j].Name })
		jsonResponse(w, peers)
	})
	mux.HandleFunc("POST /tasks/{id}/peers", func(w http.ResponseWriter, r *http.Request) {
		var p Peer
		if decodeRequest(w, r, &p, (MaxPieces/8)*2+(64<<10)) != nil {
			http.Error(w, "invalid peer record", http.StatusBadRequest)
			return
		}
		cert := r.TLS.PeerCertificates[0]
		host, port, err := net.SplitHostPort(p.Address)
		n, portErr := strconv.Atoi(port)
		if err != nil || portErr != nil || n < 1 || n > 65535 || cert.VerifyHostname(host) != nil {
			http.Error(w, "advertised address must match member certificate", http.StatusBadRequest)
			return
		}
		if len(p.Sources) > 512 {
			http.Error(w, "too many source counters", http.StatusBadRequest)
			return
		}
		var received int64
		for name, size := range p.Sources {
			if !memberName.MatchString(name) || size <= 0 || size > p.Downloaded-received {
				http.Error(w, "invalid source counter", http.StatusBadRequest)
				return
			}
			received += size
		}
		p.Name, p.Updated = cert.Subject.CommonName, time.Now()
		t.mu.Lock()
		defer t.mu.Unlock()
		id := r.PathValue("id")
		m, ok := t.tasks[id]
		if !ok {
			http.NotFound(w, r)
			return
		}
		if len(p.Pieces) != (len(m.Pieces)+7)/8 || p.Downloaded < 0 || p.Uploaded < 0 {
			http.Error(w, "invalid peer progress", http.StatusBadRequest)
			return
		}
		if t.leases[id] == nil {
			t.leases[id] = make(map[string]Peer)
		}
		t.leases[id][p.Name] = p
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("DELETE /tasks/{id}/peers", func(w http.ResponseWriter, r *http.Request) {
		t.mu.Lock()
		delete(t.leases[r.PathValue("id")], r.TLS.PeerCertificates[0].Subject.CommonName)
		t.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}

type TrackerClient struct {
	base   string
	client *http.Client
}

func NewTrackerClient(address string, id Identity, trackerName string) (*TrackerClient, error) {
	if !memberName.MatchString(trackerName) {
		return nil, errors.New("invalid Tracker certificate name")
	}
	u, err := url.Parse(address)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
		(u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("tracker must be an https origin")
	}
	u.Path = ""
	tlsConfig := id.clientTLS()
	tlsConfig.VerifyConnection = func(state tls.ConnectionState) error {
		if state.PeerCertificates[0].Subject.CommonName != trackerName {
			return errors.New("server certificate name does not match Tracker")
		}
		return nil
	}
	return &TrackerClient{base: u.String(), client: &http.Client{Timeout: 12 * time.Second,
		Transport:     &http.Transport{TLSClientConfig: tlsConfig, IdleConnTimeout: 30 * time.Second},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

func (c *TrackerClient) call(ctx context.Context, method, path string, input, output any) error {
	var body io.Reader
	if input != nil {
		data, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
	}
	r, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return err
	}
	r.Header.Set("Content-Type", "application/json")
	response, err := c.client.Do(r)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode/100 != 2 {
		data, _ := io.ReadAll(io.LimitReader(response.Body, 512))
		return fmt.Errorf("tracker %s: %s", response.Status, data)
	}
	if output == nil {
		return nil
	}
	return json.NewDecoder(io.LimitReader(response.Body, manifestLimit)).Decode(output)
}

func (c *TrackerClient) Publish(ctx context.Context, m Manifest) error {
	return c.call(ctx, "POST", "/tasks", m, nil)
}

func (c *TrackerClient) Manifest(ctx context.Context, id string) (Manifest, error) {
	var m Manifest
	if !validHex(id, 32) {
		return m, errors.New("invalid task ID")
	}
	if err := c.call(ctx, "GET", "/tasks/"+id, nil, &m); err != nil {
		return m, err
	}
	if m.ID != id {
		return m, errors.New("tracker returned another task")
	}
	return m, m.Validate()
}

func (c *TrackerClient) Tasks(ctx context.Context) ([]Task, error) {
	var tasks []Task
	err := c.call(ctx, "GET", "/tasks", nil, &tasks)
	return tasks, err
}

func (c *TrackerClient) Peers(ctx context.Context, id string) ([]Peer, error) {
	var peers []Peer
	err := c.call(ctx, "GET", "/tasks/"+id+"/peers", nil, &peers)
	return peers, err
}

func (p Peer) Progress(m Manifest) (int, int64) {
	if len(p.Pieces) != (len(m.Pieces)+7)/8 {
		return 0, 0
	}
	count := 0
	var total int64
	for i := range m.Pieces {
		if hasBit(p.Pieces, i) {
			count++
			total += int64(m.PieceLength(i))
		}
	}
	return count, total
}

func (p Peer) Coverage(m Manifest, bins int) []int {
	bins = min(bins, len(m.Pieces))
	result := make([]int, bins)
	if len(p.Pieces) != (len(m.Pieces)+7)/8 {
		return result
	}
	for i := range result {
		start, end := i*len(m.Pieces)/bins, (i+1)*len(m.Pieces)/bins
		for piece := start; piece < end; piece++ {
			if hasBit(p.Pieces, piece) {
				result[i]++
			}
		}
		result[i] = result[i] * 100 / (end - start)
	}
	return result
}
