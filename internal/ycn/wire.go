package ycn

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"time"
)

const blockSize = 16 << 10
const wireTimeout = 12 * time.Second

func handshake(conn net.Conn, m Manifest, id [20]byte, initiator bool) error {
	var payload [68]byte
	copy(payload[:20], "\x13BitTorrent protocol")
	hash, _ := hex.DecodeString(m.InfoHash)
	copy(payload[28:48], hash)
	copy(payload[48:], id[:])
	readHandshake := func() error {
		var received [68]byte
		if _, err := io.ReadFull(conn, received[:]); err != nil {
			return err
		}
		if !bytes.Equal(payload[:20], received[:20]) || !bytes.Equal(hash, received[28:48]) {
			return errors.New("BitTorrent handshake did not match the task")
		}
		return nil
	}
	if initiator {
		if _, err := conn.Write(payload[:]); err != nil {
			return err
		}
		return readHandshake()
	}
	if err := readHandshake(); err != nil {
		return err
	}
	_, err := conn.Write(payload[:])
	return err
}

func readFrame(r io.Reader) ([]byte, error) {
	var prefix [4]byte
	if _, err := io.ReadFull(r, prefix[:]); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(prefix[:])
	if size > max(blockSize+9, (MaxPieces+7)/8+1) {
		return nil, errors.New("peer message too large")
	}
	msg := make([]byte, int(size))
	_, err := io.ReadFull(r, msg)
	return msg, err
}

func writeFrame(w io.Writer, kind byte, parts ...[]byte) error {
	size := 1
	for _, part := range parts {
		size += len(part)
	}
	var header [5]byte
	binary.BigEndian.PutUint32(header[:4], uint32(size))
	header[4] = kind
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	for _, part := range parts {
		if _, err := w.Write(part); err != nil {
			return err
		}
	}
	return nil
}

func (n *Node) serve(conn net.Conn) error {
	defer conn.Close()
	stop := context.AfterFunc(n.ctx, func() { conn.Close() })
	defer stop()
	conn.SetDeadline(time.Now().Add(wireTimeout))
	if err := handshake(conn, n.manifest, n.peerID, false); err != nil {
		return err
	}
	writer := bufio.NewWriterSize(conn, blockSize+64)
	if err := writeFrame(writer, 5, n.snapshot().Pieces); err != nil {
		return err
	}
	if err := writeFrame(writer, 1); err != nil {
		return err
	}
	if err := writer.Flush(); err != nil {
		return err
	}
	reader := bufio.NewReader(conn)
	var file *os.File
	current := -1
	defer func() {
		if file != nil {
			file.Close()
		}
	}()
	block := make([]byte, blockSize)
	interested := false
	for {
		conn.SetDeadline(time.Now().Add(wireTimeout))
		msg, err := readFrame(reader)
		if err != nil {
			return err
		}
		if len(msg) == 0 {
			continue
		}
		switch msg[0] {
		case 2:
			interested = len(msg) == 1
		case 3:
			interested = false
		case 6:
			if !interested || len(msg) != 13 {
				return errors.New("invalid BitTorrent request")
			}
			index := int(binary.BigEndian.Uint32(msg[1:5]))
			begin := int(binary.BigEndian.Uint32(msg[5:9]))
			length := int(binary.BigEndian.Uint32(msg[9:13]))
			if index < 0 || index >= len(n.manifest.Pieces) || begin < 0 || length <= 0 || length > blockSize ||
				begin > n.manifest.PieceLength(index)-length || !n.has(index) {
				return errors.New("requested block is unavailable")
			}
			if index != current {
				if file != nil {
					file.Close()
				}
				file, err = n.store.openVerified(n.manifest.Pieces[index], n.manifest.PieceLength(index))
				if err != nil {
					n.markMissing(index)
					return err
				}
				current = index
			}
			if _, err := file.ReadAt(block[:length], int64(begin)); err != nil {
				n.markMissing(index)
				return err
			}
			if err := n.limitUpload(length); err != nil {
				return err
			}
			conn.SetWriteDeadline(time.Now().Add(wireTimeout))
			if err := writeFrame(writer, 7, msg[1:9], block[:length]); err != nil {
				return err
			}
			if err := writer.Flush(); err != nil {
				return err
			}
			n.uploaded.Add(int64(length))
		default:
			return errors.New("unsupported BitTorrent message")
		}
	}
}

type wireClient struct {
	net.Conn
	r      *bufio.Reader
	w      *bufio.Writer
	source string
}

func (n *Node) connect(ctx context.Context, p Peer) (*wireClient, error) {
	tlsDialer := tls.Dialer{NetDialer: &net.Dialer{Timeout: 4 * time.Second}, Config: n.id.clientTLS()}
	conn, err := tlsDialer.DialContext(ctx, "tcp", p.Address)
	if err != nil {
		return nil, err
	}
	if conn.(*tls.Conn).ConnectionState().PeerCertificates[0].Subject.CommonName != p.Name {
		conn.Close()
		return nil, errors.New("peer certificate name does not match Tracker")
	}
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	conn.SetDeadline(time.Now().Add(wireTimeout))
	if err := handshake(conn, n.manifest, n.peerID, true); err != nil {
		conn.Close()
		return nil, err
	}
	client := &wireClient{conn, bufio.NewReader(conn), bufio.NewWriter(conn), p.Name}
	if err := writeFrame(client.w, 2); err != nil {
		conn.Close()
		return nil, err
	}
	if err := client.w.Flush(); err != nil {
		conn.Close()
		return nil, err
	}
	for range 2 {
		msg, err := readFrame(client.r)
		if err != nil {
			conn.Close()
			return nil, err
		}
		if len(msg) == 1 && msg[0] == 1 {
			return client, nil
		}
	}
	conn.Close()
	return nil, errors.New("peer did not unchoke connection")
}

type blockRequest struct{ piece, begin, length int }

func (w *wireClient) fetch(ctx context.Context, n *Node, indices []int, pipeline int) (int64, error) {
	stop := context.AfterFunc(ctx, func() { w.Close() })
	defer stop()
	offsets := make([]blockRequest, 0)
	for _, i := range indices {
		size := n.manifest.PieceLength(i)
		for offset := 0; offset < size; offset += blockSize {
			offsets = append(offsets, blockRequest{i, offset, min(blockSize, size-offset)})
		}
	}
	var downloaded int64
	next := 0
	var data []byte
	for i, want := range offsets {
		w.SetDeadline(time.Now().Add(wireTimeout))
		for next < min(i+pipeline, len(offsets)) {
			block := offsets[next]
			var args [12]byte
			binary.BigEndian.PutUint32(args[0:4], uint32(block.piece))
			binary.BigEndian.PutUint32(args[4:8], uint32(block.begin))
			binary.BigEndian.PutUint32(args[8:12], uint32(block.length))
			if err := writeFrame(w.w, 6, args[:]); err != nil {
				return downloaded, err
			}
			next++
		}
		if err := w.w.Flush(); err != nil {
			return downloaded, err
		}
		msg, err := readFrame(w.r)
		if err != nil {
			return downloaded, err
		}
		if len(msg) != 9+want.length || msg[0] != 7 ||
			binary.BigEndian.Uint32(msg[1:5]) != uint32(want.piece) ||
			binary.BigEndian.Uint32(msg[5:9]) != uint32(want.begin) {
			return downloaded, errors.New("unexpected BitTorrent piece message")
		}
		if want.begin == 0 {
			data = make([]byte, n.manifest.PieceLength(want.piece))
		}
		copy(data[want.begin:], msg[9:])
		if want.begin+want.length == len(data) {
			if !n.manifest.matchesSHA1(want.piece, data) {
				return downloaded, fmt.Errorf("piece %d: SHA-1 does not match the torrent", want.piece)
			}
			if err := n.store.Put(n.manifest.Pieces[want.piece], data); err != nil {
				return downloaded, fmt.Errorf("piece %d: %w", want.piece, err)
			}
			downloaded += int64(len(data))
			n.received(want.piece, w.source, len(data))
		}
	}
	return downloaded, nil
}

func newPeerID() ([20]byte, error) {
	var id [20]byte
	copy(id[:], "-YC0100-")
	_, err := rand.Read(id[8:])
	return id, err
}
