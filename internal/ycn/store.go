package ycn

import (
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

const (
	MinPiece  = 16 * 1024
	MaxPiece  = 16 * 1024 * 1024
	MaxPieces = 262144
)

type Manifest struct {
	ID        string   `json:"id"`
	Name      string   `json:"name"`
	Size      int64    `json:"size"`
	PieceSize int      `json:"piece_size"`
	Pieces    []string `json:"pieces_sha256"`
	PieceSHA1 string   `json:"pieces_sha1"`
	SHA256    string   `json:"sha256"`
	InfoHash  string   `json:"info_hash"`
	CID       string   `json:"cid,omitempty"`
}

func (m Manifest) PieceLength(index int) int {
	return int(min(int64(m.PieceSize), m.Size-int64(index)*int64(m.PieceSize)))
}

func validHex(s string, bytes int) bool {
	if len(s) != 2*bytes || s != strings.ToLower(s) {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

func (m Manifest) infoHash() string {
	pieces, _ := hex.DecodeString(m.PieceSHA1)
	hash := sha1.New()
	fmt.Fprintf(hash, "d6:lengthi%de4:name%d:%s12:piece lengthi%de6:pieces%d:", m.Size, len(m.Name), m.Name, m.PieceSize, len(pieces))
	hash.Write(pieces)
	io.WriteString(hash, "7:privatei1ee")
	return hex.EncodeToString(hash.Sum(nil))
}

func (m Manifest) identity() string {
	m.ID = ""
	data, _ := json.Marshal(m)
	return digest(data)
}

func (m *Manifest) SetCID(cid string) {
	m.CID = cid
	m.ID = m.identity()
}

func (m Manifest) Validate() error {
	if !validHex(m.ID, 32) || !validHex(m.SHA256, 32) || m.Name == "" || m.Name == "." || m.Name == ".." ||
		len(m.Name) > 255 || strings.ContainsAny(m.Name, "/\\\x00") ||
		m.PieceSize < MinPiece || m.PieceSize > MaxPiece || m.PieceSize&(m.PieceSize-1) != 0 ||
		m.Size < 0 || m.Size > int64(m.PieceSize)*MaxPieces {
		return errors.New("invalid manifest metadata")
	}
	if int64(len(m.Pieces)) != (m.Size+int64(m.PieceSize)-1)/int64(m.PieceSize) ||
		!validHex(m.PieceSHA1, len(m.Pieces)*20) {
		return errors.New("invalid piece count or SHA-1 list")
	}
	for _, piece := range m.Pieces {
		if !validHex(piece, 32) {
			return errors.New("invalid piece digest")
		}
	}
	if m.CID != "" && (!strings.HasPrefix(m.CID, "bafy") && !strings.HasPrefix(m.CID, "bafk") ||
		strings.ContainsFunc(m.CID, func(r rune) bool { return (r < 'a' || r > 'z') && (r < '2' || r > '7') }) ||
		len(m.CID) != 59) {
		return errors.New("invalid UnixFS CID")
	}
	if m.InfoHash != m.infoHash() || m.ID != m.identity() {
		return errors.New("manifest identity mismatch")
	}
	return nil
}

func digest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (m Manifest) matchesSHA1(index int, data []byte) bool {
	sum := sha1.Sum(data)
	offset := index * sha1.Size * 2
	return hex.EncodeToString(sum[:]) == m.PieceSHA1[offset:offset+sha1.Size*2]
}

type Store string

func (s Store) path(hash string) string {
	return filepath.Join(string(s), hash[:2], hash)
}

func (s Store) Read(hash string, size int) ([]byte, error) {
	f, err := os.Open(s.path(hash))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, int64(size)+1))
	if err != nil {
		return nil, err
	}
	if len(data) != size || digest(data) != hash {
		return nil, errors.New("cached piece failed verification")
	}
	return data, nil
}

func (s Store) Has(hash string, size int) bool {
	_, err := s.Read(hash, size)
	return err == nil
}

func (s Store) openVerified(hash string, size int) (*os.File, error) {
	f, err := os.Open(s.path(hash))
	if err != nil {
		return nil, err
	}
	sum := sha256.New()
	n, err := io.Copy(sum, io.LimitReader(f, int64(size)+1))
	if err == nil && (n != int64(size) || hex.EncodeToString(sum.Sum(nil)) != hash) {
		err = errors.New("cached piece failed verification")
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func (s Store) Put(hash string, data []byte) error {
	if digest(data) != hash {
		return errors.New("piece SHA-256 mismatch")
	}
	path := s.path(hash)
	if s.Has(hash, len(data)) {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	return atomicFile(path, func(w io.Writer) error {
		_, err := w.Write(data)
		return err
	})
}

func atomicFile(path string, write func(io.Writer) error) error {
	return commitFile(path, write, os.Rename)
}

func commitFile(path string, write func(io.Writer) error, commit func(string, string) error) error {
	file, err := os.CreateTemp(filepath.Dir(path), ".yatcomnet-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	defer file.Close()
	if err := write(file); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return commit(file.Name(), path)
}

func (s Store) Import(ctx context.Context, path string, pieceSize int) (Manifest, error) {
	if pieceSize < MinPiece || pieceSize > MaxPiece || pieceSize&(pieceSize-1) != 0 {
		return Manifest{}, errors.New("piece size must be a power of two between 16 KiB and 16 MiB")
	}
	file, err := os.Open(path)
	if err != nil {
		return Manifest{}, err
	}
	defer file.Close()
	stat, err := file.Stat()
	if err != nil {
		return Manifest{}, err
	}
	if !stat.Mode().IsRegular() || stat.Size() > int64(pieceSize)*MaxPieces {
		return Manifest{}, errors.New("input must be a regular file within the piece count limit")
	}
	m := Manifest{Name: filepath.Base(path), PieceSize: pieceSize, Pieces: []string{}}
	whole := sha256.New()
	var pieceSHA1 strings.Builder
	buf := make([]byte, pieceSize)
	for {
		if err := ctx.Err(); err != nil {
			return Manifest{}, err
		}
		n, err := io.ReadFull(file, buf)
		if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
			return Manifest{}, err
		}
		if n == 0 {
			break
		}
		if len(m.Pieces) == MaxPieces {
			return Manifest{}, errors.New("piece count limit exceeded")
		}
		piece := buf[:n]
		whole.Write(piece)
		sha1sum := sha1.Sum(piece)
		pieceSHA1.WriteString(hex.EncodeToString(sha1sum[:]))
		hash := digest(piece)
		if err := s.Put(hash, piece); err != nil {
			return Manifest{}, err
		}
		m.Pieces = append(m.Pieces, hash)
		m.Size += int64(n)
		if err == io.ErrUnexpectedEOF {
			break
		}
	}
	m.PieceSHA1 = pieceSHA1.String()
	m.SHA256 = hex.EncodeToString(whole.Sum(nil))
	m.InfoHash = m.infoHash()
	m.ID = m.identity()
	return m, m.Validate()
}

func (s Store) Assemble(ctx context.Context, m Manifest, path string) error {
	return commitFile(path, func(w io.Writer) error { return s.writeContent(ctx, m, w) }, os.Link)
}

func (s Store) writeContent(ctx context.Context, m Manifest, w io.Writer) error {
	whole := sha256.New()
	output := io.MultiWriter(w, whole)
	for index, hash := range m.Pieces {
		if err := ctx.Err(); err != nil {
			return err
		}
		data, err := s.Read(hash, m.PieceLength(index))
		if err != nil {
			return fmt.Errorf("read piece %d: %w", index, err)
		}
		if _, err := output.Write(data); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if hex.EncodeToString(whole.Sum(nil)) != m.SHA256 {
		return errors.New("reconstructed SHA-256 mismatch")
	}
	return nil
}
