package source

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/MoloF/unifraud/internal/config"
)

// Connection returns how a client of Kafka reaches the brokers of a source or an
// output: their addresses, the authentication, the trust and the log. login and
// trust are nil when the config has no such block. An error names the key of the
// config and never the password.
func Connection(brokers []string, login *config.SASL, trust *config.TLS, log *SparseLog) ([]kgo.Opt, error) {
	options := []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.WithLogger(clientLog{log}),
		kgo.WithHooks(connectLog{log}),
		// The client would push its metrics to a broker that asks for them.
		kgo.DisableClientMetrics(),
	}
	if login != nil {
		mechanism, err := saslMechanism(login)
		if err != nil {
			return nil, fmt.Errorf("sasl.mechanism: %w", err)
		}
		options = append(options, kgo.SASL(mechanism))
	}
	if trust != nil && trust.Enabled {
		roots, err := trustOf(trust)
		if err != nil {
			return nil, fmt.Errorf("tls.ca_file: %w", err)
		}
		// The name of the server is the host of every broker.
		options = append(options, kgo.DialTLSConfig(roots))
	}
	return options, nil
}

func saslMechanism(described *config.SASL) (sasl.Mechanism, error) {
	login := scram.Auth{User: described.Username, Pass: described.Password}
	switch described.Mechanism {
	case "plain":
		return plain.Auth{User: described.Username, Pass: described.Password}.AsMechanism(), nil
	case "scram-sha-256":
		return login.AsSha256Mechanism(), nil
	case "scram-sha-512":
		return login.AsSha512Mechanism(), nil
	}
	return nil, fmt.Errorf("unknown mechanism %q", described.Mechanism)
}

// trustOf returns the config of TLS: the brokers are trusted by the roots of
// the file, or by the roots of the system when there is no file.
func trustOf(described *config.TLS) (*tls.Config, error) {
	trust := &tls.Config{MinVersion: tls.VersionTLS12}
	if described.CAFile == "" {
		return trust, nil
	}
	pem, err := os.ReadFile(described.CAFile)
	if err != nil {
		return nil, err
	}
	trust.RootCAs = x509.NewCertPool()
	if !trust.RootCAs.AppendCertsFromPEM(pem) {
		return nil, errors.New("the file holds no certificate in PEM")
	}
	return trust, nil
}

// subscription turns the topics of a source into the options of the client.
// The client takes either names or regular expressions, so one pattern among
// the topics makes all of them expressions.
func subscription(topics []string) []kgo.Opt {
	isPattern := func(topic string) bool { return strings.Contains(topic, "*") }
	if !slices.ContainsFunc(topics, isPattern) {
		return []kgo.Opt{kgo.ConsumeTopics(topics...)}
	}
	expressions := make([]string, len(topics))
	for i, topic := range topics {
		parts := strings.Split(topic, "*")
		for j := range parts {
			parts[j] = regexp.QuoteMeta(parts[j])
		}
		expressions[i] = "^" + strings.Join(parts, ".*") + "$"
	}
	return []kgo.Opt{kgo.ConsumeTopics(expressions...), kgo.ConsumeRegex()}
}

// clientLog passes the warnings and errors of the client to the log of its
// source or output: why a broker is not reached or a login is refused is seen only
// there.
type clientLog struct {
	log *SparseLog
}

// Level tells the client which lines are wanted.
func (clientLog) Level() kgo.LogLevel {
	return kgo.LogLevelWarn
}

// Log writes a line of the client.
func (l clientLog) Log(level kgo.LogLevel, message string, pairs ...any) {
	// The client numbers its levels from the most important one.
	target := slog.LevelWarn
	if level == kgo.LogLevelError {
		target = slog.LevelError
	}
	attrs := make([]slog.Attr, 0, len(pairs)/2)
	for i := 0; i+1 < len(pairs); i += 2 {
		attrs = append(attrs, slog.String(fmt.Sprint(pairs[i]), fmt.Sprint(pairs[i+1])))
	}
	l.log.Write(target, "kafka client: "+message, 1, attrs...)
}

// connectLog tells the log why a connection to a broker did not come about. The
// client itself keeps silent when a broker hangs up in the middle of a login.
type connectLog struct {
	log *SparseLog
}

// OnBrokerConnect is called by the client after every attempt.
func (l connectLog) OnBrokerConnect(broker kgo.BrokerMetadata, _ time.Duration, _ net.Conn, err error) {
	if err == nil || errors.Is(err, context.Canceled) {
		return
	}
	l.log.Write(slog.LevelWarn, "no connection to a broker", 1,
		slog.String("broker", net.JoinHostPort(broker.Host, strconv.Itoa(int(broker.Port)))), slog.String("error", err.Error()))
}
