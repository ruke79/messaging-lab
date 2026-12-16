// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package kafka

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"strings"

	"github.com/IBM/sarama"
)

// applySASL configures authentication when the environment asks for it, and leaves
// the connection alone when it does not.
//
// The demo's default listener is PLAINTEXT with no authorizer, so every client is
// the same anonymous principal and may do anything. That is fine for a demo and is
// not what a cluster looks like anywhere else, so compose.kafka-secure.yaml turns on
// SASL and an authorizer, and this is the client half of it.
//
// Only PLAIN is supported here. The .NET client and the Java client can do
// SCRAM-SHA-512 from configuration alone, but Sarama ships no SCRAM client: it
// expects the application to supply one, which would mean a new dependency for a
// mechanism the demo's overlay does not use.
func applySASL(config *sarama.Config) error {
	mechanism := os.Getenv("KAFKA_SASL_MECHANISM")
	if mechanism == "" {
		return nil
	}
	if !strings.EqualFold(mechanism, "PLAIN") {
		return fmt.Errorf("KAFKA_SASL_MECHANISM is %q; this client supports PLAIN only, because Sarama has no built-in SCRAM client", mechanism)
	}

	username := os.Getenv("KAFKA_SASL_USERNAME")
	password := os.Getenv("KAFKA_SASL_PASSWORD")
	if username == "" || password == "" {
		return fmt.Errorf("KAFKA_SASL_MECHANISM is set but KAFKA_SASL_USERNAME or KAFKA_SASL_PASSWORD is empty")
	}

	config.Net.SASL.Enable = true
	config.Net.SASL.Mechanism = sarama.SASLTypePlaintext
	config.Net.SASL.User = username
	config.Net.SASL.Password = password

	// Encryption is a separate decision from authentication. Without TLS the
	// credentials cross the network in the clear, which is why SASL_PLAINTEXT belongs
	// in a demo and SASL_SSL belongs everywhere else.
	config.Net.TLS.Enable = strings.EqualFold(os.Getenv("KAFKA_TLS_ENABLED"), "true")
	if !config.Net.TLS.Enable {
		return nil
	}

	// Enabling TLS is not the same as trusting the broker. Without a CA here Sarama
	// verifies against the system roots, which is right for a broker holding a
	// certificate from a public CA and wrong for the multi-node cluster, whose
	// certificates come from the CA that src/kafka/multinode-certs.sh generates.
	// Against that cluster the handshake then fails for an unknown authority --
	// reported as a connection error, never as a trust problem.
	caPath := os.Getenv("KAFKA_TLS_CA_LOCATION")
	if caPath == "" {
		return nil
	}
	ca, err := os.ReadFile(caPath)
	if err != nil {
		return fmt.Errorf("KAFKA_TLS_CA_LOCATION is %q: %w", caPath, err)
	}
	pool := x509.NewCertPool()
	// AppendCertsFromPEM reports only whether it found anything, so a file that is
	// the wrong kind -- a DER certificate, a private key, the keystore -- is silently
	// an empty pool and every connection fails verification. Say so here instead.
	if !pool.AppendCertsFromPEM(ca) {
		return fmt.Errorf("KAFKA_TLS_CA_LOCATION %q holds no PEM certificate; multinode-certs.sh writes one as ca-cert", caPath)
	}
	config.Net.TLS.Config = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}

	return nil
}
