package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/trydalv/kafka-tcp-sidecar/engine/internal/cloud"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func (s *server) writers(topic string) map[string]uint32 {
	if s.cfg.Mode == "confluent" {
		return s.catalog[topic]
	}
	return s.cfg.Writers
}

func connectivity(c Config) ([]kgo.Opt, cloud.Catalog, error) {
	opts := []kgo.Opt{kgo.SeedBrokers(c.Broker)}
	if c.Mode == "local" {
		return append(opts, kgo.Dialer(newBrokers(nil).Dial)), nil, nil
	}
	if c.Mode != "confluent" || c.Cloud == nil {
		return nil, nil, badConfig
	}
	kafka, err := cloud.LoadCredentials("/var/run/sidecar/kafka")
	if err != nil {
		return nil, nil, fmt.Errorf("Kafka credentials: %w", err)
	}
	registry, err := cloud.LoadCredentials("/var/run/sidecar/registry")
	if err != nil {
		return nil, nil, fmt.Errorf("Schema Registry credentials: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	catalog, err := c.Cloud.Resolve(ctx, registry, c.topics())
	if err != nil {
		return nil, nil, err
	}
	auth := plain.Auth{User: kafka.Key, Pass: kafka.Secret}
	opts = append(opts, kgo.Dialer(newBrokers(cloud.TLS()).Dial), kgo.SASL(auth.AsMechanism()))
	return opts, catalog, nil
}

// Each consumer and the shared producer get the same authenticated settings.
func newKafka(base []kgo.Opt, extra ...kgo.Opt) (*kgo.Client, error) {
	// After a broker failure the client asks at most this often which broker has taken
	// over. The default of 5 seconds could use up the 15 seconds that an event has.
	opts := append([]kgo.Opt{kgo.MetadataMinAge(time.Second)}, base...)
	return kgo.NewClient(append(opts, extra...)...)
}

func preflight(c Config) error {
	opts, _, err := connectivity(c)
	if err != nil {
		return err
	}
	client, err := newKafka(opts)
	if err != nil {
		return errors.New("Kafka configuration failed")
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := client.Ping(ctx); err != nil {
		if errors.Is(err, kerr.SaslAuthenticationFailed) {
			return errors.New("Kafka does not accept the credentials")
		}
		return errors.New("Kafka cannot be reached")
	}
	return checkTopics(ctx, client, c)
}

// checkTopics lists every configured topic that is missing or out of reach.
func checkTopics(ctx context.Context, client *kgo.Client, c Config) error {
	topics := c.topics()
	for _, sub := range c.Subscriptions {
		if sub.QuarantineTopic != "" {
			topics[sub.QuarantineTopic] = true
		}
	}
	var problems []string
	for _, topic := range names(topics) {
		if err := topicError(ctx, client, topic); err != nil {
			problems = append(problems, fmt.Sprintf("%q: %s", topic, failureReason(err)))
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("topics that cannot be used: %s", strings.Join(problems, ", "))
	}
	return nil
}

// The probe runs inside the sidecar. No dependency on remote broker health.
func probe(address, service string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	reply, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{Service: service})
	if err != nil {
		return err
	}
	if reply.Status != healthpb.HealthCheckResponse_SERVING {
		return errors.New("not serving")
	}
	return nil
}
