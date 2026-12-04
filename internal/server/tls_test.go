package server

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/devnabibia/minredis/internal/resp"
)

func TestTLSListener(t *testing.T) {
	certFile, keyFile, roots := makeTLSFixture(t)
	s, stop := start(t, Config{TLSCertFile: certFile, TLSKeyFile: keyFile})
	defer stop()

	nc, err := tls.Dial("tcp", s.Addr(), &tls.Config{
		RootCAs:    roots,
		MinVersion: tls.VersionTLS12,
	})
	if err != nil {
		t.Fatalf("TLS dial: %v", err)
	}
	defer nc.Close()

	if _, err := nc.Write(resp.EncodeCommand([]string{"PING"})); err != nil {
		t.Fatal(err)
	}
	reply, err := resp.NewReader(nc).ReadValue()
	if err != nil {
		t.Fatal(err)
	}
	if got := reply.String(); got != "+PONG" {
		t.Fatalf("PING reply = %s, want +PONG", got)
	}
}

func TestTLSRequiresCertificateAndKeyPair(t *testing.T) {
	if _, err := New(Config{TLSCertFile: "server.crt"}); err == nil {
		t.Fatal("expected error when TLS key is missing")
	}
	if _, err := New(Config{TLSKeyFile: "server.key"}); err == nil {
		t.Fatal("expected error when TLS certificate is missing")
	}
}

func makeTLSFixture(t *testing.T) (string, string, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certFile := filepath.Join(dir, "server.crt")
	keyFile := filepath.Join(dir, "server.key")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(mustRead(t, certFile)) {
		t.Fatal("could not add test certificate to root pool")
	}
	return certFile, keyFile, roots
}

func mustRead(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}
