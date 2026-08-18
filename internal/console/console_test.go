package console

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLiveDemoPublishesAndTransfers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	d := newDemo(ctx, 512<<10, 1<<20)
	defer d.close()
	handler := New(nil, d, nil).handler("")
	start := func(header bool) *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", "http://127.0.0.1/api/demo/start", nil)
		if header {
			req.Header.Set("X-YatComNet-Demo", "1")
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		return w
	}
	if code := start(false).Code; code != http.StatusForbidden {
		t.Fatalf("unmarked browser action accepted: %d", code)
	}
	if code := start(true).Code; code != http.StatusAccepted {
		t.Fatalf("demo start returned %d", code)
	}
	if code := start(true).Code; code != http.StatusConflict {
		t.Fatalf("concurrent demo start returned %d", code)
	}
	for ctx.Err() == nil {
		req := httptest.NewRequest("GET", "http://127.0.0.1/api/view", nil).WithContext(ctx)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		var view View
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &view) != nil {
			t.Fatal(w.Code, w.Body.String())
		}
		if view.Demo.Phase == "error" {
			t.Fatal(view.Demo.Error)
		}
		if view.Demo.Phase == "complete" {
			if view.Task == nil || len(view.Peers) != 4 || len(view.Demo.Verified) != 3 {
				t.Fatalf("incomplete demo: %+v", view)
			}
			for _, p := range view.Peers {
				if p.Name != "origin" && (p.VerifiedBytes != view.Task.Size || len(p.Sources) == 0) {
					t.Fatalf("missing real telemetry: %+v", p)
				}
			}
			client, _, _ := d.view()
			monitor := New(client, nil, nil).handler("test-access")
			query := httptest.NewRequest("GET", "http://127.0.0.1/api/view?task="+view.Task.ID, nil)
			response := httptest.NewRecorder()
			monitor.ServeHTTP(response, query)
			if response.Code != http.StatusUnauthorized {
				t.Fatal("monitor exposed task metadata without access token", response.Code)
			}
			query.Header.Set("Authorization", "Bearer test-access")
			response = httptest.NewRecorder()
			monitor.ServeHTTP(response, query)
			if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &view) != nil ||
				view.Task == nil || len(view.Peers) != 4 {
				t.Fatal("authenticated monitor could not query the Tracker", response.Body.String())
			}
			query.Host = "dashboard.example"
			response = httptest.NewRecorder()
			monitor.ServeHTTP(response, query)
			if response.Code != http.StatusForbidden {
				t.Fatal("dashboard allowed an external Host", response.Code)
			}
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal(ctx.Err())
}

func TestBenchmarkWithoutResults(t *testing.T) {
	h := New(nil, nil, nil).handler("")
	req := httptest.NewRequest("GET", "http://127.0.0.1/api/benchmark", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	var rows []Benchmark
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &rows) != nil || rows == nil || len(rows) != 0 {
		t.Fatal(w.Code, w.Body.String())
	}
}

func TestBenchmarkFromCSV(t *testing.T) {
	path := filepath.Join(t.TempDir(), "summary.csv")
	data := "mode,nodes,rtt_ms,makespan_seconds,source_payload_fraction\nadaptive,3,12.5,1.25,0.75\n"
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	rows, err := LoadBenchmark(path)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	New(nil, nil, rows).handler("").ServeHTTP(w, httptest.NewRequest("GET", "http://127.0.0.1/api/benchmark", nil))
	var response []Benchmark
	expected := Benchmark{Mode: "adaptive", Nodes: 3, RTT: 12.5, Seconds: 1.25, SourceFraction: 0.75}
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &response) != nil || len(response) != 1 || response[0] != expected {
		t.Fatal(w.Code, w.Body.String())
	}
}
