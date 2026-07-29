package kafka

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"os"
	"strings"

	segsasl "github.com/segmentio/kafka-go/sasl"
	segplain "github.com/segmentio/kafka-go/sasl/plain"
	segscram "github.com/segmentio/kafka-go/sasl/scram"
	"github.com/twmb/franz-go/pkg/kgo"
	franzplain "github.com/twmb/franz-go/pkg/sasl/plain"
	franzscram "github.com/twmb/franz-go/pkg/sasl/scram"
)

// SASL mechanism names accepted by AuthConfig.SASLMechanism (case-insensitive).
const (
	SASLPlain       = "plain"
	SASLScramSha256 = "scram-sha-256"
	SASLScramSha512 = "scram-sha-512"
)

// AuthConfig holds authentication/encryption settings for broker connections.
// A nil *AuthConfig (or the zero value) means plaintext without authentication,
// preserving the previous default behavior.
type AuthConfig struct {
	SASLMechanism string // "", "plain", "scram-sha-256", "scram-sha-512"
	SASLUsername  string
	SASLPassword  string
	TLSEnabled    bool   // enable TLS (use with SASL for SASL_SSL, alone for SSL)
	TLSSkipVerify bool   // skip server certificate verification (self-signed certs, port-forwarding)
	TLSCAFile     string // optional PEM file with CA certificate(s) to trust
}

// saslEnabled reports whether a SASL mechanism is configured (nil-safe).
func (c *AuthConfig) saslEnabled() bool {
	return c != nil && c.SASLMechanism != ""
}

// tlsEnabled reports whether TLS is configured (nil-safe).
func (c *AuthConfig) tlsEnabled() bool {
	return c != nil && c.TLSEnabled
}

// Validate normalizes the mechanism name and checks the configuration for
// consistency. It should be called once after parsing CLI flags.
func (c *AuthConfig) Validate() error {
	if c == nil {
		return nil
	}
	c.SASLMechanism = strings.ToLower(strings.TrimSpace(c.SASLMechanism))
	switch c.SASLMechanism {
	case "", SASLPlain, SASLScramSha256, SASLScramSha512:
	default:
		return fmt.Errorf("unsupported SASL mechanism %q (supported: %s, %s, %s)",
			c.SASLMechanism, SASLPlain, SASLScramSha256, SASLScramSha512)
	}
	if c.SASLMechanism != "" {
		if c.SASLUsername == "" {
			return fmt.Errorf("SASL mechanism %q requires a username (-sasl-username or KAFKATOP_SASL_USERNAME)", c.SASLMechanism)
		}
		if c.SASLPassword == "" {
			return fmt.Errorf("SASL mechanism %q requires a password (-sasl-password or KAFKATOP_SASL_PASSWORD)", c.SASLMechanism)
		}
	} else if c.SASLUsername != "" || c.SASLPassword != "" {
		return fmt.Errorf("SASL username/password provided but no mechanism selected (use -sasl-mechanism)")
	}
	if c.TLSCAFile != "" && !c.TLSEnabled {
		return fmt.Errorf("-tls-ca-file requires -tls")
	}
	if c.TLSSkipVerify && !c.TLSEnabled {
		return fmt.Errorf("-tls-skip-verify requires -tls")
	}
	return nil
}

// tlsConfig builds a *tls.Config, or returns (nil, nil) when TLS is disabled.
func (c *AuthConfig) tlsConfig() (*tls.Config, error) {
	if !c.tlsEnabled() {
		return nil, nil
	}
	cfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: c.TLSSkipVerify, // #nosec G402 -- opt-in via -tls-skip-verify
	}
	if c.TLSCAFile != "" {
		pem, err := os.ReadFile(c.TLSCAFile)
		if err != nil {
			return nil, fmt.Errorf("failed to read CA file %s: %w", c.TLSCAFile, err)
		}
		pool, err := x509.SystemCertPool()
		if err != nil || pool == nil {
			pool = x509.NewCertPool()
		}
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("no valid CA certificates found in %s", c.TLSCAFile)
		}
		cfg.RootCAs = pool
	}
	return cfg, nil
}

// segmentioMechanism builds the SASL mechanism for the segmentio/kafka-go
// client (used by kafka.Dialer and kafka.Transport), or (nil, nil) if disabled.
func (c *AuthConfig) segmentioMechanism() (segsasl.Mechanism, error) {
	if !c.saslEnabled() {
		return nil, nil
	}
	switch c.SASLMechanism {
	case SASLPlain:
		return segplain.Mechanism{Username: c.SASLUsername, Password: c.SASLPassword}, nil
	case SASLScramSha256:
		return segscram.Mechanism(segscram.SHA256, c.SASLUsername, c.SASLPassword)
	case SASLScramSha512:
		return segscram.Mechanism(segscram.SHA512, c.SASLUsername, c.SASLPassword)
	}
	return nil, fmt.Errorf("unsupported SASL mechanism %q", c.SASLMechanism)
}

// franzSASLOpt builds the kgo.Opt enabling SASL for the franz-go client, or
// (nil, nil) if disabled.
func (c *AuthConfig) franzSASLOpt() (kgo.Opt, error) {
	if !c.saslEnabled() {
		return nil, nil
	}
	switch c.SASLMechanism {
	case SASLPlain:
		return kgo.SASL(franzplain.Auth{User: c.SASLUsername, Pass: c.SASLPassword}.AsMechanism()), nil
	case SASLScramSha256:
		return kgo.SASL(franzscram.Auth{User: c.SASLUsername, Pass: c.SASLPassword}.AsSha256Mechanism()), nil
	case SASLScramSha512:
		return kgo.SASL(franzscram.Auth{User: c.SASLUsername, Pass: c.SASLPassword}.AsSha512Mechanism()), nil
	}
	return nil, fmt.Errorf("unsupported SASL mechanism %q", c.SASLMechanism)
}

// wrapTLS upgrades an established connection to TLS, using the host part of
// serverAddress as the SNI/verification name. Used by the custom franz-go
// dialer paths (-use-initial-broker-only, -dns-map) where kgo.DialTLSConfig
// would be bypassed. Returns the connection unchanged when TLS is disabled.
func (c *AuthConfig) wrapTLS(ctx context.Context, conn net.Conn, serverAddress string, base *tls.Config) (net.Conn, error) {
	if base == nil {
		return conn, nil
	}
	cfg := base.Clone()
	if cfg.ServerName == "" {
		host := serverAddress
		if h, _, err := net.SplitHostPort(serverAddress); err == nil {
			host = h
		}
		cfg.ServerName = host
	}
	tlsConn := tls.Client(conn, cfg)
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		conn.Close()
		return nil, fmt.Errorf("TLS handshake with %s failed: %w", serverAddress, err)
	}
	return tlsConn, nil
}
