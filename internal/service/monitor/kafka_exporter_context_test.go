package monitor

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"kafka-management-platform/internal/models"
)

func TestGetAdminClientDeadlineClosesBootstrapConnection(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	accepted := make(chan struct{}, 4)
	closed := make(chan struct{}, 4)
	var connections sync.Map
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			connections.Store(conn, struct{}{})
			accepted <- struct{}{}
			go func(conn net.Conn) {
				defer connections.Delete(conn)
				defer conn.Close()
				_, _ = io.Copy(io.Discard, conn)
				select {
				case closed <- struct{}{}:
				default:
				}
			}(conn)
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		connections.Range(func(key, _ interface{}) bool {
			_ = key.(net.Conn).Close()
			return true
		})
	})

	cluster := &models.Cluster{
		ClusterID:        11,
		ClusterName:      "deadline-test",
		BootstrapServers: listener.Addr().String(),
		AuthType:         models.AuthTypeNone,
	}
	service := NewKafkaExporterService(&metricsClusterRepoStub{cluster: cluster}, nil, "")
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()

	resultCh := make(chan error, 1)
	start := time.Now()
	go func() {
		client, err := service.getAdminClient(ctx, cluster.ClusterID)
		if client != nil {
			_ = client.Close()
		}
		resultCh <- err
	}()

	select {
	case <-accepted:
	case <-time.After(time.Second):
		t.Fatal("AdminClient constructor did not connect to the bootstrap server")
	}

	select {
	case err := <-resultCh:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("getAdminClient error = %v, want context deadline exceeded", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("getAdminClient did not return after the deadline")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("getAdminClient took %s after a 150ms deadline", elapsed)
	}

	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("bootstrap connection remained open after getAdminClient returned")
	}
}
