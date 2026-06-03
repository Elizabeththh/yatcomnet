package ycn

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

type Node struct {
	ctx        context.Context
	id         Identity
	client     *TrackerClient
	manifest   Manifest
	store      Store
	address    string
	peerID     [20]byte
	mu         sync.Mutex
	pieces     []byte
	group      []int
	members    [][]int
	remaining  int
	sources    map[string]int64
	downloaded atomic.Int64
	uploaded   atomic.Int64
	dirty      atomic.Bool
	uploadRate int64
	uploadMu   sync.Mutex
	announceMu sync.Mutex
	nextUpload time.Time
}

func StartNode(ctx context.Context, id Identity, client *TrackerClient, m Manifest, store Store, listen, host string, rate int64) (*Node, error) {
	if rate < 0 || (rate > 0 && rate < 256<<10) {
		return nil, errors.New("upload limit must be zero or at least 256 KiB/s")
	}
	if err := m.Validate(); err != nil {
		return nil, err
	}
	peerID, err := newPeerID()
	if err != nil {
		return nil, err
	}
	n := &Node{ctx: ctx, id: id, client: client, manifest: m, store: store, peerID: peerID,
		pieces: make([]byte, (len(m.Pieces)+7)/8), group: make([]int, len(m.Pieces)),
		remaining: len(m.Pieces), uploadRate: rate, sources: make(map[string]int64)}
	type contentKey struct {
		sha256, sha1 string
		size         int
	}
	groups := make(map[contentKey]int)
	for i, hash := range m.Pieces {
		key := contentKey{hash, m.PieceSHA1[i*40 : (i+1)*40], m.PieceLength(i)}
		group, exists := groups[key]
		if !exists {
			group = len(n.members)
			groups[key] = group
			n.members = append(n.members, nil)
		}
		n.group[i] = group
		n.members[group] = append(n.members[group], i)
	}
	for _, members := range n.members {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		i := members[0]
		if data, err := store.Read(m.Pieces[i], m.PieceLength(i)); err == nil && m.matchesSHA1(i, data) {
			n.markPresent(i)
		}
	}
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return nil, err
	}
	_, port, _ := net.SplitHostPort(ln.Addr().String())
	n.address = net.JoinHostPort(host, port)
	if err := n.announce(ctx); err != nil {
		ln.Close()
		return nil, err
	}
	go n.accept(tls.NewListener(ln, id.serverTLS()))
	go n.announceLoop(ln)
	slog.Info("peer listening", "node", id.Name, "task", m.ID, "address", n.address)
	return n, nil
}

func (n *Node) Address() string { return n.address }
func (n *Node) Uploaded() int64 { return n.uploaded.Load() }

func (n *Node) snapshot() Peer {
	n.mu.Lock()
	defer n.mu.Unlock()
	// Use a non-nil empty byte slice for zero-length files.
	pieces := make([]byte, len(n.pieces))
	copy(pieces, n.pieces)
	return Peer{Address: n.address, Pieces: pieces, Downloaded: n.downloaded.Load(), Uploaded: n.uploaded.Load(), Sources: maps.Clone(n.sources)}
}

func (n *Node) received(index int, name string, size int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.markPresentLocked(index)
	if n.sources[name] != 0 || len(n.sources) < 512 {
		n.sources[name] += int64(size)
	}
	n.downloaded.Add(int64(size))
	n.dirty.Store(true)
}

func (n *Node) Report(ctx context.Context) error {
	return n.announce(ctx)
}

func (n *Node) has(i int) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return hasBit(n.pieces, i)
}

func (n *Node) markPresent(i int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.markPresentLocked(i)
}

func (n *Node) markPresentLocked(i int) {
	if hasBit(n.pieces, i) {
		return
	}
	for _, index := range n.members[n.group[i]] {
		setBit(n.pieces, index)
	}
	n.remaining -= len(n.members[n.group[i]])
	n.dirty.Store(true)
}

func (n *Node) markMissing(i int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !hasBit(n.pieces, i) {
		return
	}
	for _, index := range n.members[n.group[i]] {
		clearBit(n.pieces, index)
	}
	n.remaining += len(n.members[n.group[i]])
	n.dirty.Store(true)
}

func (n *Node) announce(ctx context.Context) error {
	n.announceMu.Lock()
	defer n.announceMu.Unlock()
	return n.client.call(ctx, "POST", "/tasks/"+n.manifest.ID+"/peers", n.snapshot(), nil)
}

func (n *Node) announceLoop(ln net.Listener) {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	last := time.Now()
	for {
		select {
		case <-n.ctx.Done():
			ln.Close()
			return
		case now := <-ticker.C:
			if !n.dirty.Swap(false) && now.Sub(last) < heartbeat {
				continue
			}
			last = now
			req, cancel := context.WithTimeout(n.ctx, 3*time.Second)
			err := n.announce(req)
			cancel()
			if err != nil && n.ctx.Err() == nil {
				slog.Warn("tracker heartbeat failed", "task", n.manifest.ID, "error", err)
			}
		}
	}
}

func (n *Node) accept(ln net.Listener) {
	slots := make(chan struct{}, 128)
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		select {
		case slots <- struct{}{}:
			go func() {
				defer func() { <-slots }()
				if err := n.serve(conn); err != nil && n.ctx.Err() == nil {
					slog.Debug("peer connection closed", "error", err)
				}
			}()
		default:
			conn.Close()
		}
	}
}

func (n *Node) limitUpload(size int) error {
	if n.uploadRate == 0 {
		return nil
	}
	n.uploadMu.Lock()
	now := time.Now()
	if n.nextUpload.Before(now) {
		n.nextUpload = now
	}
	n.nextUpload = n.nextUpload.Add(time.Second * time.Duration(size) / time.Duration(n.uploadRate))
	wait := n.nextUpload.Sub(now)
	n.uploadMu.Unlock()
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-n.ctx.Done():
		return n.ctx.Err()
	}
}

func (n *Node) Seed() error {
	n.mu.Lock()
	missing := n.remaining
	n.mu.Unlock()
	if missing > 0 {
		return fmt.Errorf("%d pieces missing from local cache", missing)
	}
	<-n.ctx.Done()
	return nil
}

func EnsureOutput(path string) error {
	if _, err := os.Lstat(path); err == nil {
		return fmt.Errorf("output already exists: %s", path)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
