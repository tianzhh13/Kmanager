package kafka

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

func TestTopicPartitionOffsetQueriesRespectCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	client := &AdminClient{}
	partitions := map[string][]int32{"topic": {0, 1}}

	if _, err := client.GetTopicPartitionOffsetsContext(ctx, partitions); !errors.Is(err, context.Canceled) {
		t.Fatalf("GetTopicPartitionOffsetsContext error = %v, want context.Canceled", err)
	}
	if _, err := client.GetTopicPartitionStartOffsetsContext(ctx, partitions); !errors.Is(err, context.Canceled) {
		t.Fatalf("GetTopicPartitionStartOffsetsContext error = %v, want context.Canceled", err)
	}
}

func TestAdminClientConstructionDeadlineClosesPendingConnections(t *testing.T) {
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

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	cluster := &models.Cluster{
		ClusterID:        11,
		ClusterName:      "deadline-test",
		BootstrapServers: listener.Addr().String(),
		AuthType:         models.AuthTypeNone,
	}
	type result struct {
		client *AdminClient
		err    error
	}
	resultCh := make(chan result, 1)
	start := time.Now()
	go func() {
		client, err := NewAdminClientWithKerberosContext(ctx, cluster, "", "")
		resultCh <- result{client: client, err: err}
	}()

	select {
	case <-accepted:
	case <-time.After(time.Second):
		t.Fatal("Sarama did not open a bootstrap connection")
	}

	var got result
	select {
	case got = <-resultCh:
	case <-time.After(2 * time.Second):
		t.Fatal("AdminClient construction did not stop after the deadline")
	}
	if got.client != nil {
		_ = got.client.Close()
		t.Fatal("AdminClient unexpectedly returned after its deadline")
	}
	if !errors.Is(got.err, context.DeadlineExceeded) {
		t.Fatalf("construction error = %v, want context deadline exceeded", got.err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("construction took %s after a 150ms deadline", elapsed)
	}

	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("bootstrap connection remained open after the deadline")
	}
}

func TestResolvingDialerStopsUsingInitializationContextAfterSuccess(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()

	ctx, cancel := context.WithCancel(context.Background())
	dialer := &resolvingDialer{
		resolver:     func(host string) string { return host },
		timeout:      time.Second,
		initCtx:      ctx,
		initializing: true,
		connections:  make(map[net.Conn]struct{}),
	}
	dialer.finishInitialization(nil)
	cancel()

	clientConn, err := dialer.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatalf("dial after successful initialization: %v", err)
	}
	defer clientConn.Close()

	serverConn, err := listener.Accept()
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	_ = serverConn.Close()
}
