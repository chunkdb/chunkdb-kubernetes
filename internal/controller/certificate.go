package controller

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"slices"
	"time"
)

const (
	authorityLife   = 10 * 365 * 24 * time.Hour
	certificateLife = 90 * 24 * time.Hour
	// certificateWarning is how long before its end the operator warns about a certificate.
	certificateWarning = 30 * 24 * time.Hour
	// clockSkew lets a server with a slow clock accept a new certificate.
	clockSkew = time.Hour
)

// pair is a certificate with its key in PEM form.
type pair struct{ certificate, key []byte }

// newAuthority makes the CA of one group.
func newAuthority(random io.Reader, now time.Time, group string) (pair, error) {
	return sign(random, &x509.Certificate{
		Subject:   pkix.Name{CommonName: "chunkdb group " + group},
		NotBefore: now.Add(-clockSkew), NotAfter: now.Add(authorityLife),
		IsCA: true, BasicConstraintsValid: true, MaxPathLenZero: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}, nil)
}

// newCertificate makes a server certificate that the CA signs.
func newCertificate(random io.Reader, now time.Time, authority pair, names []string) (pair, error) {
	parent, err := tls.X509KeyPair(authority.certificate, authority.key)
	if err != nil {
		return pair{}, errors.New("the CA of the operator and its key do not belong together")
	}
	return sign(random, &x509.Certificate{
		DNSNames: names, NotBefore: now.Add(-clockSkew), NotAfter: now.Add(certificateLife),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}, &parent)
}

func sign(random io.Reader, template *x509.Certificate, parent *tls.Certificate) (pair, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), random)
	if err != nil {
		return pair{}, err
	}
	serial := make([]byte, 16)
	if _, err := io.ReadFull(random, serial); err != nil {
		return pair{}, err
	}
	serial[0] &= 0x7f
	template.SerialNumber = new(big.Int).SetBytes(serial)
	issuer, signer := template, any(key)
	if parent != nil {
		issuer, signer = parent.Leaf, parent.PrivateKey
	}
	der, err := x509.CreateCertificate(random, template, issuer, key.Public(), signer)
	if err != nil {
		return pair{}, err
	}
	secret, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return pair{}, err
	}
	return pair{
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: secret}),
	}, nil
}

// checkCertificate says what is wrong with a server certificate, or when it ends. No text of it holds a key.
func checkCertificate(p pair, bundle []byte, names []string, now time.Time) (ends time.Time, err error) {
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(bundle) {
		return ends, errors.New("ca.crt holds no certificate")
	}
	own, err := tls.X509KeyPair(p.certificate, p.key)
	if err != nil {
		return ends, errors.New("tls.crt and tls.key are no certificate with its key")
	}
	between := x509.NewCertPool()
	for _, der := range own.Certificate[1:] {
		if c, err := x509.ParseCertificate(der); err == nil {
			between.AddCert(c)
		}
	}
	leaf := own.Leaf
	switch {
	case now.After(leaf.NotAfter):
		return leaf.NotAfter, fmt.Errorf("the certificate ended on %s", leaf.NotAfter.UTC().Format(time.DateOnly))
	case now.Before(leaf.NotBefore):
		return leaf.NotAfter, fmt.Errorf("the certificate begins on %s", leaf.NotBefore.UTC().Format(time.DateOnly))
	}
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: roots, Intermediates: between, CurrentTime: now}); err != nil {
		return leaf.NotAfter, errors.New("the certificates in ca.crt do not verify the certificate for servers")
	}
	for _, name := range names {
		if leaf.VerifyHostname(name) != nil {
			return leaf.NotAfter, fmt.Errorf("the certificate does not have the name %s", name)
		}
	}
	return leaf.NotAfter, nil
}

// certificatesOf returns the certificates of a bundle in their raw form.
func certificatesOf(bundle []byte) [][]byte {
	var out [][]byte
	for {
		var block *pem.Block
		if block, bundle = pem.Decode(bundle); block == nil {
			return out
		}
		if block.Type == "CERTIFICATE" {
			out = append(out, block.Bytes)
		}
	}
}

// covers is true if a bundle has every certificate of another one, and at least one.
func covers(bundle, other []byte) bool {
	have, want := certificatesOf(bundle), certificatesOf(other)
	for _, c := range want {
		if !slices.ContainsFunc(have, func(h []byte) bool { return bytes.Equal(h, c) }) {
			return false
		}
	}
	return len(want) > 0
}

// join puts the certificates of both bundles into one.
func join(bundle, more []byte) []byte {
	out := append(bytes.TrimRight(bytes.Clone(bundle), "\n"), '\n')
	for _, c := range certificatesOf(more) {
		one := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: c})
		if !covers(out, one) {
			out = append(out, one...)
		}
	}
	return out
}
