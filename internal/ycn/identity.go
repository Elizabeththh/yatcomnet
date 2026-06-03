package ycn

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"time"
)

var memberName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)

type Identity struct {
	Name  string
	cert  tls.Certificate
	roots *x509.CertPool
}

func (id Identity) serverTLS() *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{id.cert},
		ClientCAs: id.roots, ClientAuth: tls.RequireAndVerifyClientCert}
}

func (id Identity) clientTLS() *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{id.cert}, RootCAs: id.roots}
}

func read(path, name string) ([]byte, error) {
	return os.ReadFile(filepath.Join(path, name))
}

func writeExclusive(dir, name string, data []byte) error {
	f, err := os.OpenFile(filepath.Join(dir, name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	return errors.Join(err, f.Close())
}

func certificate(name string, days int) (*x509.Certificate, error) {
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	now := time.Now()
	return &x509.Certificate{SerialNumber: serial, Subject: pkix.Name{CommonName: name},
		NotBefore: now.Add(-5 * time.Minute), NotAfter: now.AddDate(0, 0, days),
		BasicConstraintsValid: true}, err
}

func makeCert(template, parent *x509.Certificate, signer ed25519.PrivateKey) ([]byte, []byte, error) {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	if signer == nil {
		signer = private
	}
	data, err := x509.CreateCertificate(rand.Reader, template, parent, public, signer)
	if err != nil {
		return nil, nil, err
	}
	key, err := x509.MarshalPKCS8PrivateKey(private)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: data}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}), err
}

func InitNetwork(path string) error {
	if err := os.Mkdir(path, 0700); err != nil {
		return err
	}
	if err := os.Mkdir(filepath.Join(path, "members"), 0700); err != nil {
		return err
	}
	ca, err := certificate("YatComNet private CA", 3650)
	if err != nil {
		return err
	}
	ca.IsCA = true
	ca.MaxPathLenZero = true
	ca.KeyUsage = x509.KeyUsageCertSign
	cert, key, err := makeCert(ca, ca, nil)
	if err != nil {
		return err
	}
	var secret [32]byte
	if _, err := rand.Read(secret[:]); err != nil {
		return err
	}
	for _, file := range []struct {
		name string
		data []byte
	}{
		{"ca.pem", cert}, {"ca-key.pem", key},
		{"swarm.key", []byte("/key/swarm/psk/1.0.0/\n/base16/\n" + hex.EncodeToString(secret[:]) + "\n")},
	} {
		if err := writeExclusive(path, file.name, file.data); err != nil {
			return err
		}
	}
	return nil
}

func IssueIdentity(authority, out, name string, hosts []string) (err error) {
	if !memberName.MatchString(name) || len(hosts) == 0 {
		return errors.New("member needs a valid name and at least one IP or DNS SAN")
	}
	leaf, err := certificate(name, 365)
	if err != nil {
		return err
	}
	for _, host := range hosts {
		if ip := net.ParseIP(host); ip != nil {
			leaf.IPAddresses = append(leaf.IPAddresses, ip)
		} else if host != "" && !regexp.MustCompile(`[^a-zA-Z0-9.-]`).MatchString(host) {
			leaf.DNSNames = append(leaf.DNSNames, host)
		} else {
			return errors.New("invalid SAN")
		}
	}
	leaf.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}
	leaf.KeyUsage = x509.KeyUsageDigitalSignature
	caBytes, err := read(authority, "ca.pem")
	if err != nil {
		return err
	}
	keyBytes, err := read(authority, "ca-key.pem")
	if err != nil {
		return err
	}
	pair, err := tls.X509KeyPair(caBytes, keyBytes)
	if err != nil {
		return err
	}
	parent, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return err
	}
	key, ok := pair.PrivateKey.(ed25519.PrivateKey)
	if !ok {
		return errors.New("unsupported signing key")
	}
	cert, private, err := makeCert(leaf, parent, key)
	if err != nil {
		return err
	}
	members := filepath.Join(authority, "members")
	if err := writeExclusive(members, name, cert); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			os.Remove(filepath.Join(members, name))
		}
	}()
	if err := os.Mkdir(out, 0700); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			os.RemoveAll(out)
		}
	}()
	for _, file := range []struct {
		name string
		data []byte
	}{
		{"ca.pem", caBytes}, {"member.pem", cert}, {"member-key.pem", private},
	} {
		if err := writeExclusive(out, file.name, file.data); err != nil {
			return err
		}
	}
	return nil
}

func LoadIdentity(path string) (Identity, error) {
	ca, err := read(path, "ca.pem")
	if err != nil {
		return Identity{}, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return Identity{}, errors.New("invalid CA PEM")
	}
	pair, err := tls.LoadX509KeyPair(filepath.Join(path, "member.pem"), filepath.Join(path, "member-key.pem"))
	if err != nil {
		return Identity{}, err
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil || !memberName.MatchString(leaf.Subject.CommonName) {
		return Identity{}, errors.New("invalid member certificate")
	}
	return Identity{Name: leaf.Subject.CommonName, cert: pair, roots: roots}, nil
}
