package monitor

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"kafka-management-platform/pkg/victoriametrics"
)

func TestRunCancelableQueryClosesClientOnDeadline(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	started := make(chan struct{})
	closed := make(chan struct{})
	var closeOnce sync.Once
	closeClient := func() { closeOnce.Do(func() { close(closed) }) }

	result := make(chan error, 1)
	go func() {
		_, err := runCancelableQuery(ctx, closeClient, func() (string, error) {
			close(started)
			<-closed
			return "", nil
		})
		result <- err
	}()

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("query did not start")
	}
	cancel()

	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("query did not return after cancellation")
	}

	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("client was not closed after cancellation")
	}
}

func TestRunCancelableQueryReturnsResultAndClosesClient(t *testing.T) {
	ctx := context.Background()
	closed := false

	value, err := runCancelableQuery(ctx, func() { closed = true }, func() (int, error) {
		return 42, nil
	})
	if err != nil {
		t.Fatalf("runCancelableQuery returned error: %v", err)
	}
	if value != 42 {
		t.Fatalf("value = %d, want 42", value)
	}
	if !closed {
		t.Fatal("client was not closed after query completed")
	}
}

func TestGetClusterStatsWithoutVMDoesNotConnectToKafka(t *testing.T) {
	service := NewService(nil, nil, victoriametrics.NewClient("", "", false), "")
	const clusterID = int64(987654321)

	stats := service.GetClusterStats(context.Background(), []int64{clusterID})
	if _, ok := stats.BrokerCounts[clusterID]; ok {
		t.Fatalf("broker count unexpectedly present: %+v", stats.BrokerCounts)
	}
	if status := stats.HealthStatusByID[clusterID]; status != "unknown" {
		t.Fatalf("health status = %q, want unknown", status)
	}
}
