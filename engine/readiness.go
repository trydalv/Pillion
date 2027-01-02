package main

import (
	"sync"

	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// The name under which the health service says whether every configured subscription
// is open. The overall status, without a name, only says that the sidecar runs. The
// application starts after that one, so it must never wait for a subscription.
const subscriptionsOpen = "subscriptions"

// An admission check for consumer rollouts. Successful contact belongs to
// this stream only. No records or nonempty assignments are required.
const subscriptionsJoined = "subscriptions-joined"

type subscriptionStage uint8

const (
	streamClosed subscriptionStage = iota
	streamOpen
	streamJoined
)

// readiness knows the subscriptions that an application has open right now.
type readiness struct {
	mu   sync.Mutex
	open map[string]subscriptionStage
}

func (s *server) setStage(name string, stage subscriptionStage) {
	s.ready.mu.Lock()
	defer s.ready.mu.Unlock()
	if s.ready.open == nil {
		s.ready.open = map[string]subscriptionStage{}
	}
	if stage != streamClosed {
		s.ready.open[name] = stage
	} else {
		delete(s.ready.open, name)
	}
	s.report()
}

// reportReady sets the first status. Without subscriptions there is nothing to wait for.
func (s *server) reportReady() {
	s.ready.mu.Lock()
	defer s.ready.mu.Unlock()
	s.report()
}

// report needs the lock, so that an older status never replaces a newer one. After a
// shutdown has begun, the health service keeps NOT_SERVING whatever it gets.
func (s *server) report() {
	if s.health == nil {
		return
	}
	status := healthpb.HealthCheckResponse_NOT_SERVING
	if len(s.ready.open) == len(s.cfg.Subscriptions) {
		status = healthpb.HealthCheckResponse_SERVING
	}
	s.health.SetServingStatus(subscriptionsOpen, status)
	// An empty subscription list cannot certify publisher access.
	if len(s.cfg.Subscriptions) == 0 {
		status = healthpb.HealthCheckResponse_NOT_SERVING
	}
	for _, stage := range s.ready.open {
		if stage != streamJoined {
			status = healthpb.HealthCheckResponse_NOT_SERVING
			break
		}
	}
	s.health.SetServingStatus(subscriptionsJoined, status)
}
