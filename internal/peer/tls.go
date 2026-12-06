package peer

import (
	"crypto/ed25519"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"net/url"
	"strings"
	"time"
)

// Peer links are mutually authenticated TLS, with the certificates derived from
// the cluster key.
//
// The reasoning, since the alternatives all look reasonable until you follow
// them through:
//
// A public CA is not available — these are machines on a LAN with names like
// barn.local, with no public DNS and nothing to prove ownership of. A private
// CA works but puts an openssl ceremony between the operator and an encrypted
// cluster, and a security measure that requires a ceremony is one that does not
// get used. Trust-on-first-use pinning needs no ceremony, but the first contact
// with an impostor hands it the cluster key, which is the one secret worth
// protecting here.
//
// The operator already distributes exactly one secret to every node. Deriving a
// certificate authority from it gives proper verification with no new work, and
// because both ends present a certificate, a party without the key cannot
// complete a handshake at all — so the key never reaches a non-member to be
// replayed. Anyone holding the key can mint any certificate, but anyone holding
// the key is already a full member of the cluster: that is the existing trust
// model, unchanged.
//
// Nothing is persisted. Every key here is derived, so a node reconstructs the
// same certificate on every start, and rotating the cluster key rotates the
// whole chain — which is already the documented response to a disclosed key.

// The strings below still say "chatagents", the project's name before it was
// unumara, and must keep saying it. Every one of them is an input to the
// derived chain: the HKDF info strings pick the keys, the CA's name and the SAN
// scheme are in the certificates that chain verification compares. Changing
// any of them gives a node a different CA from the same cluster key, so it
// could not complete a handshake with any node still running an older build,
// and a cluster upgraded one machine at a time would partition for the
// duration. The schema check that makes drift visible runs over the link, so
// the operator would see handshake failures, not a message. The name a byte
// string carries is invisible to everyone; the compatibility is not.
const (
	// caInfo and leafInfo separate the derived keys. Two keys from one secret
	// must not be derivable from each other, and HKDF's info parameter is what
	// keeps them distinct.
	caInfo   = "chatagents/peer-ca/v1"
	leafInfo = "chatagents/peer-node/v1/"
	// certLifetime is deliberately long and fixed. Rotation here means
	// rotating the cluster key, which replaces the whole chain; an expiry
	// would instead stop a working cluster at an arbitrary future moment for
	// no gain.
	certLifetime = 20 * 365 * 24 * time.Hour
	// nodeURIScheme labels the node id in the certificate's SAN, so the
	// identity being asserted is unmistakably this cluster's and not a
	// hostname that happens to match.
	nodeURIScheme = "chatagents-node"
)

// ErrNoPeerCert is returned when a peer presented no verified certificate.
var ErrNoPeerCert = errors.New("peer presented no verified certificate")

// Authority issues and verifies the certificates for one cluster.
type Authority struct {
	ca    *x509.Certificate
	caKey ed25519.PrivateKey
	roots *x509.CertPool
	// fingerprint identifies the cluster's chain, for logging. Two nodes with
	// different cluster keys produce different fingerprints, which is a far
	// more useful thing to see in a log than a handshake failure.
	fingerprint string
}

// DeriveAuthority builds the cluster's certificate authority from its key.
// The same key always yields the same authority, on every machine.
func DeriveAuthority(clusterKey string) (*Authority, error) {
	if strings.TrimSpace(clusterKey) == "" {
		return nil, errors.New("peer tls: a cluster key is required")
	}
	caKey, err := deriveKey(clusterKey, caInfo)
	if err != nil {
		return nil, err
	}

	tmpl := &x509.Certificate{
		SerialNumber:          serialFor("ca"),
		Subject:               pkix.Name{CommonName: "chatagents cluster CA"},
		NotBefore:             epoch(),
		NotAfter:              epoch().Add(certLifetime),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLen:            0,
		MaxPathLenZero:        true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, caKey.Public(), caKey)
	if err != nil {
		return nil, fmt.Errorf("peer tls: creating the cluster CA: %w", err)
	}
	ca, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, fmt.Errorf("peer tls: parsing the cluster CA: %w", err)
	}

	roots := x509.NewCertPool()
	roots.AddCert(ca)
	sum := sha256.Sum256(der)
	return &Authority{
		ca: ca, caKey: caKey, roots: roots,
		fingerprint: hex.EncodeToString(sum[:8]),
	}, nil
}

// Fingerprint identifies this cluster's chain. Nodes log it at startup, so two
// machines configured with different keys can be spotted by comparing a line
// of output rather than by interpreting a handshake failure.
func (a *Authority) Fingerprint() string { return a.fingerprint }

// leafFor issues the certificate for one node, bound to its id.
func (a *Authority) leafFor(nodeID string) (tls.Certificate, error) {
	if nodeID == "" {
		return tls.Certificate{}, errors.New("peer tls: a node id is required")
	}
	key, err := deriveKey(nodeID+"\x00"+string(a.caKey.Seed()), leafInfo+nodeID)
	if err != nil {
		return tls.Certificate{}, err
	}

	uri, err := nodeURI(nodeID)
	if err != nil {
		return tls.Certificate{}, err
	}
	tmpl := &x509.Certificate{
		SerialNumber: serialFor(nodeID),
		Subject:      pkix.Name{CommonName: nodeID},
		NotBefore:    epoch(),
		NotAfter:     epoch().Add(certLifetime),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		// Both, because every node is a server to the peers that dial it and
		// a client to the peers it dials.
		ExtKeyUsage: []x509.ExtKeyUsage{
			x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth,
		},
		BasicConstraintsValid: true,
		URIs:                  []*url.URL{uri},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, a.ca, key.Public(), a.caKey)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("peer tls: issuing a node certificate: %w", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("peer tls: parsing a node certificate: %w", err)
	}
	return tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  key,
		Leaf:        leaf,
	}, nil
}

// ServerConfig is the configuration for a node's peer listener. A client
// certificate is required outright, because this listener serves only the peer
// protocol — no browser ever reaches it, so there is nothing to be lenient for.
func (a *Authority) ServerConfig(nodeID string) (*tls.Config, error) {
	leaf, err := a.leafFor(nodeID)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		Certificates: []tls.Certificate{leaf},
		MinVersion:   tls.VersionTLS13,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    a.roots,
	}, nil
}

// ClientConfig is the configuration for dialling a peer.
//
// InsecureSkipVerify is set, which deserves an explanation rather than a
// suppressed linter: it disables Go's *hostname* check only, and
// VerifyPeerCertificate below then does the full chain verification itself. A
// hostname is the wrong identity to check here — a node is reached by whatever
// address gossip happened to supply, which may be a name, an IP, or a
// different name on each machine, while its node id is stable and is what the
// certificate asserts. Skipping verification altogether would accept any
// certificate at all; this accepts only one issued by the cluster's own CA.
func (a *Authority) ClientConfig(nodeID string) (*tls.Config, error) {
	leaf, err := a.leafFor(nodeID)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		Certificates:          []tls.Certificate{leaf},
		MinVersion:            tls.VersionTLS13,
		RootCAs:               a.roots,
		InsecureSkipVerify:    true,
		VerifyPeerCertificate: a.verify,
	}, nil
}

// verify checks a presented chain against the cluster CA, ignoring hostnames.
func (a *Authority) verify(rawCerts [][]byte, _ [][]*x509.Certificate) error {
	if len(rawCerts) == 0 {
		return ErrNoPeerCert
	}
	leaf, err := x509.ParseCertificate(rawCerts[0])
	if err != nil {
		return fmt.Errorf("peer tls: unparseable peer certificate: %w", err)
	}
	intermediates := x509.NewCertPool()
	for _, der := range rawCerts[1:] {
		if c, err := x509.ParseCertificate(der); err == nil {
			intermediates.AddCert(c)
		}
	}
	if _, err := leaf.Verify(x509.VerifyOptions{
		Roots:         a.roots,
		Intermediates: intermediates,
		KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}); err != nil {
		return fmt.Errorf("peer tls: peer certificate was not issued by this cluster "+
			"(is -cluster-key the same on both machines?): %w", err)
	}
	if _, err := NodeIDFromCert(leaf); err != nil {
		return err
	}
	return nil
}

// NodeIDFromCert reads the node id a certificate asserts.
//
// Taken from the SAN rather than the common name: a URI SAN in this cluster's
// own scheme cannot be mistaken for anything else, whereas a common name is a
// free-text field that happens to hold an id by convention.
func NodeIDFromCert(cert *x509.Certificate) (string, error) {
	for _, uri := range cert.URIs {
		if uri.Scheme != nodeURIScheme {
			continue
		}
		id := strings.TrimPrefix(uri.Opaque, "//")
		if id == "" {
			id = strings.TrimPrefix(uri.Path, "/")
		}
		if id == "" {
			id = uri.Host
		}
		if id != "" {
			return id, nil
		}
	}
	return "", fmt.Errorf("peer tls: certificate for %q asserts no node id", cert.Subject.CommonName)
}

// deriveKey turns a secret and a label into a deterministic Ed25519 key.
func deriveKey(secret, info string) (ed25519.PrivateKey, error) {
	seed, err := hkdf.Key(sha256.New, []byte(secret), nil, info, ed25519.SeedSize)
	if err != nil {
		return nil, fmt.Errorf("peer tls: deriving a key: %w", err)
	}
	return ed25519.NewKeyFromSeed(seed), nil
}

// serialFor gives each certificate a stable serial, so a node reissuing its own
// certificate produces an identical one rather than a stream of new ones.
func serialFor(label string) *big.Int {
	sum := sha256.Sum256([]byte("chatagents/serial/v1/" + label))
	// Clear the top bit: a serial number must be positive.
	sum[0] &= 0x7f
	return new(big.Int).SetBytes(sum[:16])
}

// epoch is the fixed NotBefore for every derived certificate. A wall-clock
// "now" would make certificates differ between machines and churn on restart,
// and nodes already tolerate each other's clocks being wrong.
func epoch() time.Time {
	return time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
}

func nodeURI(nodeID string) (*url.URL, error) {
	u, err := url.Parse(nodeURIScheme + "://" + nodeID)
	if err != nil {
		return nil, fmt.Errorf("peer tls: node id %q cannot be put in a certificate: %w", nodeID, err)
	}
	return u, nil
}
