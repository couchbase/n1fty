//  Copyright 2026-Present Couchbase, Inc.
//
//  Use of this software is governed by the Business Source License included
//  in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
//  in that file, in accordance with the Business Source License, use of this
//  software will be governed by the Apache License, Version 2.0, included in
//  the file licenses/APL2.txt.

package n1fty

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/couchbase/query/datastore"
)

// certFiles writes a self-signed certificate (also usable as the CA) and its
// key to dir, and returns their paths.
func certFiles(t *testing.T, dir, name string) (certFile, keyFile string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign |
			x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl,
		&key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certFile = filepath.Join(dir, name+".pem")
	keyFile = filepath.Join(dir, name+"_key.pem")
	err = os.WriteFile(certFile,
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600)
	if err != nil {
		t.Fatal(err)
	}
	err = os.WriteFile(keyFile,
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
		0o600)
	if err != nil {
		t.Fatal(err)
	}
	return certFile, keyFile
}

// isolateSecurityConfig starts the test with no security settings and
// restores the package's settings and HTTP client after it.
func isolateSecurityConfig(t *testing.T) {
	prevConfig := loadSecurityConfig()
	prevClient := obtainHttpClient()
	t.Cleanup(func() {
		updateSecurityConfig(prevConfig)
		httpClientM.Lock()
		httpClient = prevClient
		httpClientM.Unlock()
	})
	updateSecurityConfig(new(securityConfig))
}

type securityConfigFiles struct {
	cert, key, ca, clientCert, clientKey, missing string

	// CA files that can be read but not parsed, as while ns_server
	// rewrites them.
	emptyCA, partialCA string
}

func newSecurityConfigFiles(t *testing.T) securityConfigFiles {
	dir := t.TempDir()
	var f securityConfigFiles
	f.cert, f.key = certFiles(t, dir, "node")
	f.ca = f.cert
	f.clientCert, f.clientKey = certFiles(t, dir, "client")
	f.missing = filepath.Join(dir, "missing.pem")

	ca, err := os.ReadFile(f.ca)
	if err != nil {
		t.Fatal(err)
	}
	f.emptyCA = filepath.Join(dir, "empty_ca.pem")
	f.partialCA = filepath.Join(dir, "partial_ca.pem")
	if err := os.WriteFile(f.emptyCA, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f.partialCA, ca[:len(ca)/2], 0o600); err != nil {
		t.Fatal(err)
	}
	return f
}

func (f securityConfigFiles) conf(caFile string, encrypt, strict,
	clientCert bool) *datastore.ConnectionSecurityConfig {
	conf := &datastore.ConnectionSecurityConfig{
		CertFile:               f.cert,
		KeyFile:                f.key,
		CAFile:                 caFile,
		InternalClientCertFile: f.clientCert,
		InternalClientKeyFile:  f.clientKey,
	}
	conf.ClusterEncryptionConfig.EncryptData = encrypt
	conf.ClusterEncryptionConfig.DisableNonSSLPorts = strict
	conf.TLSConfig.ShouldClientsUseClientCert = clientCert
	return conf
}

func connTypeFor(sslHostsAvailable, nonSslHostsAvailable bool) connectionType {
	c := &ftsClient{
		sslHostsAvailable:    sslHostsAvailable,
		nonSslHostsAvailable: nonSslHostsAvailable,
	}
	c.updateConnTypeLOCKED()
	return c.connType
}

// MB-75935: encryption is turned on but the certificates can't be loaded.
// The connections to the search nodes must not stay on the non-SSL ports.
func TestEncryptionWithoutCertificatesClosesNonSSLConnections(t *testing.T) {
	isolateSecurityConfig(t)
	f := newSecurityConfigFiles(t)

	// Non-SSL connections, as set up while encryption was off.
	host := "127.0.0.1:9130"
	c := &ftsClient{
		hosts:                []string{host},
		sslHostsAvailable:    true,
		nonSslHostsAvailable: true,
		connType:             nonSslConn,
		connPool:             map[string]*connPool{host: newConnPool(host)},
	}
	c.connOpts = newGrpcOpts(c)

	if !refreshSecurityConfig(f.conf(f.missing, true, false, false)) {
		t.Fatalf("encryption was turned on, but the connections " +
			"would not be updated")
	}

	c.m.Lock()
	err := c.updateConnPoolsLOCKED(securityConfigChange)
	c.m.Unlock()
	if err == nil {
		t.Errorf("expected an error updating the connections")
	}
	if c.connType != __nilConnType || len(c.hosts) != 0 ||
		len(c.connPool) != 0 {
		t.Errorf("non-SSL connections kept: connType: %v, hosts: %v, "+
			"pools: %d", c.connType, c.hosts, len(c.connPool))
	}

	// A later topology update must not pick non-SSL either.
	if got := connTypeFor(true, true); got != __nilConnType {
		t.Errorf("connType: %v, want none", got)
	}
}

func TestSecurityConfigRefresh(t *testing.T) {
	f := newSecurityConfigFiles(t)

	type step struct {
		conf *datastore.ConnectionSecurityConfig

		wantUpdate   bool // refreshSecurityConfig's result
		wantConnType connectionType
	}

	tests := []struct {
		name  string
		steps []step
	}{
		{
			name: "settings as at query start-up",
			steps: []step{{
				conf:         &datastore.ConnectionSecurityConfig{},
				wantUpdate:   false,
				wantConnType: nonSslConn,
			}},
		},
		{
			name: "encryption on with certificates",
			steps: []step{{
				conf:         f.conf(f.ca, true, false, false),
				wantUpdate:   true,
				wantConnType: sslConn,
			}},
		},
		{
			name: "encryption on, certificate locations missing",
			steps: []step{{
				conf: &datastore.ConnectionSecurityConfig{
					ClusterEncryptionConfig: f.conf("", true, false,
						false).ClusterEncryptionConfig,
				},
				wantUpdate:   true,
				wantConnType: __nilConnType,
			}},
		},
		{
			name: "strict encryption, CA unreadable",
			steps: []step{{
				conf:         f.conf(f.missing, true, true, false),
				wantUpdate:   true,
				wantConnType: __nilConnType,
			}},
		},
		{
			name: "encryption on, CA file empty",
			steps: []step{{
				conf:         f.conf(f.emptyCA, true, false, false),
				wantUpdate:   true,
				wantConnType: __nilConnType,
			}},
		},
		{
			name: "CA file partly written, certificates loaded before kept",
			steps: []step{{
				conf:         f.conf(f.ca, true, false, false),
				wantUpdate:   true,
				wantConnType: sslConn,
			}, {
				conf:         f.conf(f.partialCA, true, false, false),
				wantUpdate:   false,
				wantConnType: sslConn,
			}},
		},
		{
			name: "certificates loaded before are kept",
			steps: []step{{
				conf:         f.conf(f.ca, true, false, false),
				wantUpdate:   true,
				wantConnType: sslConn,
			}, {
				conf:         f.conf(f.missing, true, false, false),
				wantUpdate:   false,
				wantConnType: sslConn,
			}},
		},
		{
			name: "same failure again doesn't update the connections",
			steps: []step{{
				conf:         f.conf(f.missing, true, false, false),
				wantUpdate:   true,
				wantConnType: __nilConnType,
			}, {
				conf:         f.conf(f.missing, true, false, false),
				wantUpdate:   false,
				wantConnType: __nilConnType,
			}},
		},
		{
			name: "connections resume once the certificates load",
			steps: []step{{
				conf:         f.conf(f.missing, true, false, false),
				wantUpdate:   true,
				wantConnType: __nilConnType,
			}, {
				conf:         f.conf(f.ca, true, false, false),
				wantUpdate:   true,
				wantConnType: sslConn,
			}},
		},
		{
			name: "encryption turned off while the certificates fail",
			steps: []step{{
				conf:         f.conf(f.missing, true, false, false),
				wantUpdate:   true,
				wantConnType: __nilConnType,
			}, {
				conf:         f.conf(f.missing, false, false, false),
				wantUpdate:   true,
				wantConnType: nonSslConn,
			}},
		},
		{
			name: "client certificate required but unreadable",
			steps: []step{{
				conf:         f.conf(f.ca, true, false, false),
				wantUpdate:   true,
				wantConnType: sslConn,
			}, {
				conf: func() *datastore.ConnectionSecurityConfig {
					conf := f.conf(f.ca, true, false, true)
					conf.InternalClientCertFile = f.missing
					return conf
				}(),
				wantUpdate:   true,
				wantConnType: __nilConnType,
			}},
		},
		{
			name: "client certificate required and loaded",
			steps: []step{{
				conf:         f.conf(f.ca, true, false, true),
				wantUpdate:   true,
				wantConnType: sslConn,
			}},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			isolateSecurityConfig(t)
			for i, s := range test.steps {
				prevClient := obtainHttpClient()
				prevCA := loadSecurityConfig().certInBytes
				update := refreshSecurityConfig(s.conf)
				if update != s.wantUpdate {
					t.Errorf("step %d: update connections: %v, want %v",
						i, update, s.wantUpdate)
				}
				sc := loadSecurityConfig()
				if sc.encryptionEnabled !=
					s.conf.ClusterEncryptionConfig.EncryptData {
					t.Errorf("step %d: encryption setting not applied", i)
				}
				if !update && !bytes.Equal(sc.certInBytes, prevCA) {
					t.Errorf("step %d: certificates changed without "+
						"updating the connections", i)
				}
				if !update && obtainHttpClient() != prevClient {
					t.Errorf("step %d: HTTP client replaced although the "+
						"certificates didn't load", i)
				}
				if got := connTypeFor(true, true); got != s.wantConnType {
					t.Errorf("step %d: connType: %v, want %v",
						i, got, s.wantConnType)
				}
			}
		})
	}
}

// MB-75935: a CA file that can't be parsed must not turn off verification
// of the search nodes' certificates by the HTTP client.
func TestUnparsableCANeverDisablesVerification(t *testing.T) {
	isolateSecurityConfig(t)
	f := newSecurityConfigFiles(t)

	// A server whose certificate no CA in these tests signed.
	srv := httptest.NewTLSServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {}))
	defer srv.Close()

	untrustedServerRejected := func(t *testing.T) {
		t.Helper()
		client := obtainHttpClient()
		if client == nil {
			return
		}
		tr := client.Transport.(*http.Transport)
		if tr.TLSClientConfig.InsecureSkipVerify {
			t.Errorf("HTTP client skips certificate verification")
		}
		resp, err := client.Get(srv.URL)
		if err == nil {
			resp.Body.Close()
			t.Errorf("HTTP client accepted an untrusted certificate")
		}
	}

	for name, caFile := range map[string]string{
		"empty":          f.emptyCA,
		"partly written": f.partialCA,
	} {
		t.Run(name, func(t *testing.T) {
			isolateSecurityConfig(t)
			ca, err := os.ReadFile(caFile)
			if err != nil {
				t.Fatal(err)
			}

			// No client yet: none is created.
			if err := updateHttpClient(ca); err == nil {
				t.Errorf("updateHttpClient: no error")
			}
			if obtainHttpClient() != nil {
				t.Errorf("HTTP client created from a CA that can't be parsed")
			}
			refreshSecurityConfig(f.conf(caFile, true, false, false))
			if obtainHttpClient() != nil {
				t.Errorf("HTTP client created from a CA that can't be parsed")
			}

			// A client set up before is kept.
			if !refreshSecurityConfig(f.conf(f.ca, true, false, false)) {
				t.Fatalf("certificates didn't load")
			}
			before := obtainHttpClient()
			untrustedServerRejected(t)

			if err := updateHttpClient(ca); err == nil {
				t.Errorf("updateHttpClient: no error")
			}
			refreshSecurityConfig(f.conf(caFile, true, false, false))
			if obtainHttpClient() != before {
				t.Errorf("HTTP client replaced by one built from a CA " +
					"that can't be parsed")
			}
			untrustedServerRejected(t)
		})
	}
}
