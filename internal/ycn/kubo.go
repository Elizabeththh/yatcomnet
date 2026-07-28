package ycn

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type Kubo struct {
	Repo   string
	Binary string
}

func (k Kubo) command(ctx context.Context, args ...string) *exec.Cmd {
	binary := k.Binary
	if binary == "" {
		binary = "ipfs"
	}
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Env = append(os.Environ(), "IPFS_PATH="+k.Repo, "LIBP2P_FORCE_PNET=1")
	return cmd
}

func (k Kubo) run(ctx context.Context, args ...string) ([]byte, error) {
	var stderr bytes.Buffer
	cmd := k.command(ctx, args...)
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("Kubo %s: %w %s", args[0], err, strings.TrimSpace(stderr.String()))
	}
	return out, nil
}

func (k Kubo) apiAddress() (string, error) {
	if k.Repo == "" {
		return "", errors.New("Kubo needs a repository")
	}
	socket, err := filepath.Abs(filepath.Join(k.Repo, "rpc.sock"))
	if err != nil {
		return "", err
	}
	if len(socket) > 107 {
		return "", errors.New("Kubo repository path is too long for a Unix RPC socket")
	}
	return "/unix" + socket, nil
}

func swarmKey(path string) ([]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 3 || lines[0] != "/key/swarm/psk/1.0.0/" || lines[1] != "/base16/" || !validHex(lines[2], 32) {
		return nil, errors.New("invalid private swarm key")
	}
	return data, nil
}

func (k Kubo) Init(ctx context.Context, key, listen string, swarmPort int) (err error) {
	if swarmPort < 1 || swarmPort > 65535 {
		return errors.New("invalid Kubo swarm port")
	}
	api, err := k.apiAddress()
	if err != nil {
		return err
	}
	if ip, err := netip.ParseAddr(listen); err != nil || !ip.Is4() {
		return errors.New("expected IPv4 swarm listen address")
	}
	keyData, err := swarmKey(key)
	if err != nil {
		return err
	}
	if err := os.Mkdir(k.Repo, 0700); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			os.RemoveAll(k.Repo)
		}
	}()
	if err := writeExclusive(k.Repo, "swarm.key", keyData); err != nil {
		return err
	}
	if _, err := k.run(ctx, "init", "--profile=server", "--empty-repo"); err != nil {
		return err
	}
	path := filepath.Join(k.Repo, "config")
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var cfg map[string]any
	if err := json.Unmarshal(data, &cfg); err != nil {
		return err
	}
	cfg["Bootstrap"] = []string{}
	cfg["Addresses"] = map[string]any{
		"API":     api,
		"Gateway": []string{},
		"Swarm":   []string{"/ip4/" + listen + "/tcp/" + strconv.Itoa(swarmPort)},
	}
	cfg["Routing"] = map[string]any{"Type": "none"}
	cfg["Discovery"] = map[string]any{"MDNS": map[string]any{"Enabled": false}}
	cfg["AutoConf"] = map[string]any{"Enabled": false}
	cfg["AutoNAT"] = map[string]any{"ServiceMode": "disabled"}
	cfg["Swarm"] = map[string]any{"DisableNatPortMap": true,
		"RelayClient":  map[string]any{"Enabled": false},
		"RelayService": map[string]any{"Enabled": false},
		"Transports":   map[string]any{"Network": map[string]any{"Relay": false, "QUIC": false, "WebTransport": false, "WebRTCDirect": false}},
	}
	return atomicFile(path, func(w io.Writer) error {
		encoder := json.NewEncoder(w)
		encoder.SetIndent("", "  ")
		return encoder.Encode(cfg)
	})
}

func (k Kubo) checkPrivate(running bool) error {
	api, err := k.apiAddress()
	if err != nil {
		return err
	}
	info, err := os.Stat(k.Repo)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return errors.New("private Kubo repository must be accessible only to its owner")
	}
	if _, err := swarmKey(filepath.Join(k.Repo, "swarm.key")); err != nil {
		return err
	}
	config, err := read(k.Repo, "config")
	if err != nil {
		return err
	}
	var settings struct {
		Addresses struct {
			API     string
			Gateway []string
		}
		Bootstrap []string
		Routing   struct{ Type string }
		Discovery struct{ MDNS struct{ Enabled *bool } }
		AutoConf  struct{ Enabled *bool }
	}
	if json.Unmarshal(config, &settings) != nil || settings.Addresses.API != api ||
		settings.Addresses.Gateway == nil || len(settings.Addresses.Gateway) != 0 ||
		len(settings.Bootstrap) != 0 || settings.Routing.Type != "none" ||
		settings.Discovery.MDNS.Enabled == nil || *settings.Discovery.MDNS.Enabled ||
		settings.AutoConf.Enabled == nil || *settings.AutoConf.Enabled {
		return errors.New("Kubo repository does not use the YatComNet private profile")
	}
	if running {
		actual, err := read(k.Repo, "api")
		if err != nil || strings.TrimSpace(string(actual)) != api {
			return errors.New("private Kubo daemon must be running on its repository socket")
		}
	}
	return nil
}

func (k Kubo) Daemon(ctx context.Context, output io.Writer) error {
	if err := k.checkPrivate(false); err != nil {
		return err
	}
	cmd := k.command(ctx, "daemon")
	cmd.Stdout, cmd.Stderr = output, output
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 5 * time.Second
	err := cmd.Run()
	if ctx.Err() != nil {
		return nil
	}
	return err
}

func (k Kubo) Connect(ctx context.Context, address string) error {
	if err := k.checkPrivate(true); err != nil {
		return err
	}
	if !strings.HasPrefix(address, "/ip4/") {
		return errors.New("expected explicit /ip4/.../tcp/.../p2p/... private address")
	}
	_, err := k.run(ctx, "swarm", "connect", address)
	return err
}

func (k Kubo) ID(ctx context.Context) ([]byte, error) {
	if err := k.checkPrivate(true); err != nil {
		return nil, err
	}
	return k.run(ctx, "id")
}

func (k Kubo) Add(ctx context.Context, s Store, m Manifest) (string, error) {
	if err := k.checkPrivate(true); err != nil {
		return "", err
	}
	r, w := io.Pipe()
	defer r.Close()
	done := make(chan error, 1)
	go func() {
		err := s.writeContent(ctx, m, w)
		w.CloseWithError(err)
		done <- err
	}()
	var stderr bytes.Buffer
	cmd := k.command(ctx, "add", "--quieter", "--pin=false", "--cid-version=1", "--chunker=size-262144", "--raw-leaves=true")
	cmd.Stdin, cmd.Stderr = r, &stderr
	out, err := cmd.Output()
	r.Close()
	writeErr := <-done
	if err != nil {
		return "", fmt.Errorf("Kubo add: %w %s", err, strings.TrimSpace(stderr.String()))
	}
	if writeErr != nil {
		return "", writeErr
	}
	cid := strings.TrimSpace(string(out))
	if cid == "" {
		return "", errors.New("Kubo add returned no CID")
	}
	if m.CID != "" && m.CID != cid {
		return "", errors.New("Kubo CID differs from published manifest")
	}
	if _, err := k.run(ctx, "pin", "add", cid); err != nil {
		return "", err
	}
	return cid, nil
}

func (k Kubo) Restore(ctx context.Context, m Manifest, path string) error {
	if m.CID == "" {
		return errors.New("this task has no published Kubo CID")
	}
	if err := k.checkPrivate(true); err != nil {
		return err
	}
	return commitFile(path, func(w io.Writer) error {
		var stderr bytes.Buffer
		cmd := k.command(ctx, "cat", "--length="+strconv.FormatInt(m.Size+1, 10), m.CID)
		whole := sha256.New()
		var size int64
		cmd.Stdout = countWriter{Writer: io.MultiWriter(w, whole), count: &size}
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("Kubo cat: %w %s", err, strings.TrimSpace(stderr.String()))
		}
		if size != m.Size || hex.EncodeToString(whole.Sum(nil)) != m.SHA256 {
			return errors.New("restored size or SHA-256 mismatch")
		}
		_, err := k.run(ctx, "pin", "add", m.CID)
		return err
	}, os.Link)
}

type countWriter struct {
	io.Writer
	count *int64
}

func (w countWriter) Write(p []byte) (int, error) {
	n, err := w.Writer.Write(p)
	*w.count += int64(n)
	return n, err
}
