package kafka

import (
	"os"
	"testing"

	"github.com/IBM/sarama"
)

// The CA this reads is generated material, not a fixture: src/kafka/multinode-certs.sh
// writes it, and the point of the test is that what that script produces is what this
// client accepts. Without it there is nothing to check, so the test says so and stops.
func TestApplySASLLoadsTheGeneratedCA(t *testing.T) {
	ca := os.Getenv("CA_UNDER_TEST")
	if ca == "" {
		t.Skip("set CA_UNDER_TEST to a ca-cert from src/kafka/multinode-certs.sh")
	}
	t.Setenv("KAFKA_SASL_MECHANISM", "PLAIN")
	t.Setenv("KAFKA_SASL_USERNAME", "checkout")
	t.Setenv("KAFKA_SASL_PASSWORD", "checkout-secret")
	t.Setenv("KAFKA_TLS_ENABLED", "true")
	t.Setenv("KAFKA_TLS_CA_LOCATION", ca)

	c := sarama.NewConfig()
	if err := applySASL(c); err != nil {
		t.Fatalf("applySASL: %v", err)
	}
	if !c.Net.TLS.Enable {
		t.Fatal("TLS not enabled")
	}
	if c.Net.TLS.Config == nil || c.Net.TLS.Config.RootCAs == nil {
		t.Fatal("no RootCAs: the CA was not loaded")
	}
	if n := len(c.Net.TLS.Config.RootCAs.Subjects()); n != 1 {
		t.Fatalf("RootCAs holds %d certificates, want 1", n)
	}
}

func TestApplySASLRejectsAFileThatIsNotPEM(t *testing.T) {
	bad := t.TempDir() + "/notpem"
	if err := os.WriteFile(bad, []byte("this is not a certificate\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("KAFKA_SASL_MECHANISM", "PLAIN")
	t.Setenv("KAFKA_SASL_USERNAME", "u")
	t.Setenv("KAFKA_SASL_PASSWORD", "p")
	t.Setenv("KAFKA_TLS_ENABLED", "true")
	t.Setenv("KAFKA_TLS_CA_LOCATION", bad)

	if err := applySASL(sarama.NewConfig()); err == nil {
		t.Fatal("a file with no PEM certificate was accepted")
	}
}

func TestApplySASLLeavesSystemRootsWhenNoCAIsNamed(t *testing.T) {
	t.Setenv("KAFKA_SASL_MECHANISM", "PLAIN")
	t.Setenv("KAFKA_SASL_USERNAME", "u")
	t.Setenv("KAFKA_SASL_PASSWORD", "p")
	t.Setenv("KAFKA_TLS_ENABLED", "true")
	t.Setenv("KAFKA_TLS_CA_LOCATION", "")

	c := sarama.NewConfig()
	if err := applySASL(c); err != nil {
		t.Fatalf("applySASL: %v", err)
	}
	if c.Net.TLS.Config != nil {
		t.Fatal("a tls.Config was set although no CA was named")
	}
}
