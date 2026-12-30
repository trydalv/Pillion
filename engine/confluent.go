package main

import (
	"context"
	"errors"
	"time"

	"github.com/trydalv/kafka-tcp-sidecar/engine/internal/cloud"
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
		return opts, nil, nil
	}
	if c.Mode != "confluent" || c.Cloud == nil {
		return nil, nil, badConfig
	}
	kafka, err := cloud.LoadCredentials("/var/run/sidecar/kafka")
	if err != nil {
		return nil, nil, errors.New("invalid Kafka credential mount")
	}
	registry, err := cloud.LoadCredentials("/var/run/sidecar/registry")
	if err != nil {
		return nil, nil, errors.New("invalid registry credential mount")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	catalog, err := c.Cloud.Resolve(ctx, registry, c.topics())
	if err != nil {
		return nil, nil, err
	}
	auth := plain.Auth{User: kafka.Key, Pass: kafka.Secret}
	opts = append(opts, kgo.DialTLSConfig(cloud.TLS()), kgo.SASL(auth.AsMechanism()))
	return opts, catalog, nil
}

// Each consumer and the shared producer get the same authenticated settings.
func newKafka(base []kgo.Opt, extra ...kgo.Opt) (*kgo.Client, error) {
	opts := append([]kgo.Opt{}, base...)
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
	if client.Ping(ctx) != nil {
		return errors.New("Kafka connectivity or authentication failed")
	}
	return nil
}

// The probe runs inside the sidecar. No dependency on remote broker health.
func probe(address string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	reply, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		return err
	}
	if reply.Status != healthpb.HealthCheckResponse_SERVING {
		return errors.New("not serving")
	}
	return nil
}
