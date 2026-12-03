package monitor

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"kafka-management-platform/internal/models"
)

type metricsClusterRepoStub struct {
	cluster *models.Cluster
}

func (r *metricsClusterRepoStub) Create(context.Context, *models.Cluster) error { return nil }
func (r *metricsClusterRepoStub) Update(context.Context, *models.Cluster) error { return nil }
func (r *metricsClusterRepoStub) Delete(context.Context, int64) error           { return nil }
func (r *metricsClusterRepoStub) FindByID(context.Context, int64) (*models.Cluster, error) {
	return r.cluster, nil
}
func (r *metricsClusterRepoStub) FindByName(context.Context, string) (*models.Cluster, error) {
	return r.cluster, nil
}
func (r *metricsClusterRepoStub) List(context.Context, int, int) ([]*models.Cluster, int64, error) {
	return []*models.Cluster{r.cluster}, 1, nil
}
func (r *metricsClusterRepoStub) ListByUser(context.Context, int64, models.UserRole, int, int) ([]*models.Cluster, int64, error) {
	return []*models.Cluster{r.cluster}, 1, nil
}

func TestGetClusterKafkaMetricsDoesNotWaitForJMX(t *testing.T) {
	var jmxRequests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		jmxRequests.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("kafka_server_brokertopicmetrics_messagesin_total 1\n"))
	}))
	defer server.Close()

	repo := &metricsClusterRepoStub{cluster: &models.Cluster{
		ClusterID:        11,
		ClusterName:      "test-cluster",
		BootstrapServers: "127.0.0.1:1",
		AuthType:         models.AuthTypeNone,
		JMXExporterURLs:  server.URL,
	}}
	service := NewService(repo, nil, nil, "")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if _, err := service.GetClusterKafkaMetrics(ctx, repo.cluster.ClusterID); err != nil {
		t.Fatalf("GetClusterKafkaMetrics returned error: %v", err)
	}
	if got := jmxRequests.Load(); got != 0 {
		t.Fatalf("JMX requests = %d, want 0", got)
	}
}

func TestGetClusterStatsUsesPersistedHealthStatus(t *testing.T) {
	const clusterID = int64(11)
	repo := &metricsClusterRepoStub{cluster: &models.Cluster{
		ClusterID:    clusterID,
		HealthStatus: models.ClusterHealthUnhealthy,
	}}
	service := NewService(repo, nil, nil, "")

	stats := service.GetClusterStats(context.Background(), []int64{clusterID})
	if got := stats.HealthStatusByID[clusterID]; got != string(models.ClusterHealthUnhealthy) {
		t.Fatalf("health status = %q, want %q", got, models.ClusterHealthUnhealthy)
	}
}
