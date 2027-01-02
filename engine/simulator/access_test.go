package main

import (
	"context"
	"net"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
)

// A cluster with sign-in and permissions, which would create a missing topic for
// any client that lets it.
func TestAccess(t *testing.T) {
	const topic, group, read, write, describe = 2, 3, 3, 4, 8
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.AllowAutoTopicCreation(), kfake.EnableSASL(), kfake.EnableACLs(),
		kfake.Superuser("PLAIN", "admin", "admin"),
		kfake.User("PLAIN", "limited", "limited",
			kfake.ACL{Resource: topic, Name: "access-open", Operation: read, Allow: true},
			kfake.ACL{Resource: topic, Name: "access-open", Operation: write, Allow: true},
			kfake.ACL{Resource: topic, Name: "access-seen", Operation: describe, Allow: true},
			kfake.ACL{Resource: group, Name: "access-group", Operation: read, Allow: true}),
		kfake.SeedTopics(1, "access-backlog", "access-rollout"),
		kfake.SeedTopics(2, "access-open", "access-seen", "access-hidden", "access-quarantine"),
		kfake.ListenFn(loopback))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "test", "-race", "-count=1", "-v", "-run", "^(TestMissingTopic|TestLateTopic|TestRolloutQuietGroup|TestRolloutSharedOutage|TestAccessDenied|TestBacklogAfterCredentialChange|TestPreflightTopics|TestForeignEvents)$", ".")
	cmd.Dir = ".."
	cmd.Env = append(os.Environ(), "ACCESS_SIMULATOR="+c.ListenAddrs()[0])
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
}

func loopback(_, address string) (net.Listener, error) {
	_, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	return net.Listen("tcp4", "127.0.0.1:"+port)
}
