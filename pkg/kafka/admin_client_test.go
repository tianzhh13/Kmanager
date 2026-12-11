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

	"github.com/IBM/sarama"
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

// fakeOffsetClient 仅覆盖 GetOffset 的测试用 sarama.Client 替身
// （嵌入 nil 接口：未覆盖的方法被调用时 panic，测试只触达 GetOffset）。
type fakeOffsetClient struct {
	sarama.Client
	offsets       map[string]map[int32]int64
	failPartition map[int32]bool
}

func (f *fakeOffsetClient) GetOffset(topic string, partition int32, _ int64) (int64, error) {
	if f.failPartition[partition] {
		return 0, errors.New("broker unreachable")
	}
	return f.offsets[topic][partition], nil
}

// 全部分区 offset 拉取失败必须显式返回错误（而非静默空 map）：
// 采集侧的「失败跳过序列」语义依赖该信号区分连接故障与无数据（2026-12-11 修复）。
func TestPartitionOffsetFetchTotalFailureSurfacesError(t *testing.T) {
	c := &AdminClient{client: &fakeOffsetClient{failPartition: map[int32]bool{0: true, 1: true}}}
	partitions := map[string][]int32{"topic": {0, 1}}

	if _, err := c.GetTopicPartitionOffsetsContext(context.Background(), partitions); err == nil {
		t.Fatal("total end-offset fetch failure must surface an error, got nil")
	}
	if _, err := c.GetTopicPartitionStartOffsetsContext(context.Background(), partitions); err == nil {
		t.Fatal("total start-offset fetch failure must surface an error, got nil")
	}
}

// 部分成功：保留部分结果 + nil error，失败分区由上层按分区粒度跳过。
func TestPartitionOffsetFetchPartialSuccessKeepsPartialResult(t *testing.T) {
	c := &AdminClient{client: &fakeOffsetClient{
		offsets:       map[string]map[int32]int64{"topic": {0: 100}},
		failPartition: map[int32]bool{1: true},
	}}
	partitions := map[string][]int32{"topic": {0, 1}}

	end, err := c.GetTopicPartitionOffsetsContext(context.Background(), partitions)
	if err != nil {
		t.Fatalf("partial success must not error: %v", err)
	}
	if end["topic"][0] != 100 {
		t.Fatalf("end offset for partition 0 = %d, want 100", end["topic"][0])
	}
	if _, ok := end["topic"][1]; ok {
		t.Fatal("failed partition 1 must be absent from the partial result")
	}
}
