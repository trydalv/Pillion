package main

import (
	"sync"

	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// The name under which the health service says whether every configured subscription
// is open. The overall status, without a name, only says that the sidecar runs. The
// application starts after that one, so it must never wait for a subscription.
const subscriptionsOpen = "subscriptions"

// readiness knows the subscriptions that an application has open right now.
type readiness struct {
	mu   sync.Mutex
	open map[string]bool
}

func (s *server) setOpen(name string, open bool) {
	s.ready.mu.Lock()
	defer s.ready.mu.Unlock()
	if s.ready.open == nil {
		s.ready.open = map[string]bool{}
	}
	if open {
		s.ready.open[name] = true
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
}
