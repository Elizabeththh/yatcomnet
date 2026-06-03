package ycn

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"log/slog"
	"sort"
	"sync"
	"time"
)

type DownloadOptions struct {
	Adaptive   bool
	Source     string
	Peers      int
	Pipeline   int
	MaxBatch   int
	FixedBatch int
}

type DownloadStats struct {
	Downloaded   int64            `json:"downloaded_bytes"`
	Cached       int64            `json:"cached_bytes"`
	Deduplicated int64            `json:"deduplicated_bytes"`
	Sources      map[string]int64 `json:"sources"`
	Seconds      float64          `json:"transfer_seconds"`
}

type peerState struct {
	conn    *wireClient
	address string
	busy    bool
	rate    float64
	retry   time.Time
}

type batchResult struct {
	name    string
	pieces  []int
	bytes   int64
	elapsed time.Duration
	err     error
}

func batchSize(adaptive bool, pieceSize, limit int, rate float64) int {
	if !adaptive {
		return 1
	}
	const targetSeconds = 0.25
	limit = max(1, min(limit, (16<<20)/pieceSize))
	return max(1, int(min(float64(limit), rate*targetSeconds/float64(pieceSize))))
}

func (o DownloadOptions) batchSize(pieceSize int, rate float64) int {
	if !o.Adaptive && o.FixedBatch > 0 {
		return min(o.FixedBatch, o.MaxBatch, (16<<20)/pieceSize)
	}
	return batchSize(o.Adaptive, pieceSize, o.MaxBatch, rate)
}

func (n *Node) Download(ctx context.Context, o DownloadOptions) (stats DownloadStats, err error) {
	stats = DownloadStats{Sources: make(map[string]int64)}
	if o.Peers < 1 || o.Peers > 128 || o.Pipeline < 1 || o.Pipeline > 4096 || o.MaxBatch < 1 || o.MaxBatch > 1024 {
		return stats, errors.New("peers: 1–128, pipeline: 1–4096, max-batch: 1–1024")
	}
	if o.Source != "" && (!memberName.MatchString(o.Source) || o.Source == n.id.Name) {
		return stats, errors.New("expected another member as the allowed source")
	}
	if o.FixedBatch < 0 || o.FixedBatch > o.MaxBatch {
		return stats, errors.New("fixed batch must be between 0 and max-batch")
	}
	started := time.Now()
	defer func() { stats.Seconds = time.Since(started).Seconds() }()
	initial := n.snapshot().Pieces
	for i := range n.manifest.Pieces {
		if hasBit(initial, i) {
			stats.Cached += int64(n.manifest.PieceLength(i))
		}
	}

	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	states := make(map[string]*peerState)
	defer func() {
		cancel()
		workers.Wait()
		for _, state := range states {
			if state.conn != nil {
				state.conn.Close()
			}
		}
	}()

	updates := make(chan []Peer, 1)
	workers.Add(1)
	go func() {
		defer workers.Done()
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for {
			peers, err := n.client.Peers(ctx, n.manifest.ID)
			if err == nil {
				select {
				case updates <- peers:
				case <-ctx.Done():
					return
				}
			} else if ctx.Err() == nil {
				slog.Warn("peer discovery failed", "task", n.manifest.ID, "error", err)
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()

	var peers []Peer
	var order []int
	var startIndex int
	if size := len(n.manifest.Pieces); size > 0 {
		key := sha256.Sum256([]byte(n.id.Name + ":" + n.manifest.ID))
		startIndex = int(binary.BigEndian.Uint64(key[:8]) % uint64(size))
	}
	leased := make([]bool, len(n.members))
	results := make(chan batchResult, o.Peers)
	active := 0
	for {
		n.mu.Lock()
		finished := n.remaining == 0
		n.mu.Unlock()
		if finished && active == 0 {
			stats.Deduplicated = n.manifest.Size - stats.Cached - stats.Downloaded
			slog.Info("download complete", "node", n.id.Name, "task", n.manifest.ID, "sources", len(stats.Sources), "cached_bytes", stats.Cached)
			return stats, nil
		}
		for _, p := range peers {
			if active == o.Peers {
				break
			}
			state := states[p.Name]
			if state == nil {
				state = &peerState{}
				states[p.Name] = state
			}
			if state.busy || time.Now().Before(state.retry) {
				continue
			}
			count := o.batchSize(n.manifest.PieceSize, state.rate)
			pieces := make([]int, 0, count)
			n.mu.Lock()
			for _, i := range order {
				group := n.group[i]
				if !leased[group] && !hasBit(n.pieces, i) && hasBit(p.Pieces, i) {
					leased[group] = true
					pieces = append(pieces, i)
					if len(pieces) == count {
						break
					}
				}
			}
			n.mu.Unlock()
			if len(pieces) == 0 {
				continue
			}
			state.busy = true
			active++
			workers.Add(1)
			go func() {
				defer workers.Done()
				started := time.Now()
				bytes, err := n.transfer(ctx, state, p, pieces, o.Pipeline)
				results <- batchResult{p.Name, pieces, bytes, time.Since(started), err}
			}()
		}
		select {
		case <-ctx.Done():
			return stats, ctx.Err()
		case discovered := <-updates:
			peers = peers[:0]
			present := make(map[string]bool)
			for _, p := range discovered {
				if p.Name != n.id.Name && (o.Source == "" || p.Name == o.Source) && len(p.Pieces) == len(initial) {
					peers = append(peers, p)
					present[p.Name] = true
				}
			}
			for name, state := range states {
				if !state.busy && !present[name] {
					if state.conn != nil {
						state.conn.Close()
					}
					delete(states, name)
				}
			}
			order = rarePieces(peers, n.snapshot().Pieces, len(n.manifest.Pieces), startIndex)
		case result := <-results:
			active--
			state := states[result.name]
			state.busy = false
			for _, i := range result.pieces {
				leased[n.group[i]] = false
			}
			if result.bytes > 0 {
				sample := float64(result.bytes) / max(result.elapsed.Seconds(), 0.001)
				if state.rate == 0 {
					state.rate = sample
				} else {
					state.rate = 0.7*state.rate + 0.3*sample
				}
				stats.Downloaded += result.bytes
				stats.Sources[result.name] += result.bytes
				slog.Debug("batch complete", "peer", result.name, "pieces", len(result.pieces), "bytes", result.bytes, "estimated_bytes_per_second", state.rate)
			}
			if result.err != nil {
				state.retry = time.Now().Add(time.Second)
				state.rate *= 0.5
				slog.Warn("peer batch interrupted", "peer", result.name, "error", result.err)
			}
		}
	}
}

func rarePieces(peers []Peer, local []byte, pieces, start int) []int {
	counts := make([]int, pieces)
	var order []int
	for offset := range counts {
		i := (start + offset) % pieces
		if hasBit(local, i) {
			continue
		}
		for _, p := range peers {
			if hasBit(p.Pieces, i) {
				counts[i]++
			}
		}
		if counts[i] > 0 {
			order = append(order, i)
		}
	}
	sort.SliceStable(order, func(i, j int) bool { return counts[order[i]] < counts[order[j]] })
	return order
}

func (n *Node) transfer(ctx context.Context, s *peerState, p Peer, pieces []int, pipeline int) (int64, error) {
	if s.conn != nil && s.address != p.Address {
		s.conn.Close()
		s.conn = nil
	}
	if s.conn == nil {
		conn, err := n.connect(ctx, p)
		if err != nil {
			return 0, err
		}
		s.conn, s.address = conn, p.Address
	}
	bytes, err := s.conn.fetch(ctx, n, pieces, pipeline)
	if err != nil {
		s.conn.Close()
		s.conn = nil
	}
	return bytes, err
}
