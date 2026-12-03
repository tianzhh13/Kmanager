package collector

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"kafka-management-platform/internal/models"
)

type clusterListStub struct {
	clusters    []*models.Cluster
	failOffset  int
	listOffsets []int
}

func (r *clusterListStub) Create(context.Context, *models.Cluster) error { return nil }
func (r *clusterListStub) Update(context.Context, *models.Cluster) error { return nil }
func (r *clusterListStub) Delete(context.Context, int64) error           { return nil }
func (r *clusterListStub) FindByID(context.Context, int64) (*models.Cluster, error) {
	return nil, nil
}
func (r *clusterListStub) FindByName(context.Context, string) (*models.Cluster, error) {
	return nil, nil
}
func (r *clusterListStub) List(_ context.Context, offset, limit int) ([]*models.Cluster, int64, error) {
	r.listOffsets = append(r.listOffsets, offset)
	if r.failOffset >= 0 && offset == r.failOffset {
		return nil, int64(len(r.clusters)), errors.New("list failed")
	}
	if offset >= len(r.clusters) {
		return nil, int64(len(r.clusters)), nil
	}
	end := offset + limit
	if end > len(r.clusters) {
		end = len(r.clusters)
	}
	return r.clusters[offset:end], int64(len(r.clusters)), nil
}
func (r *clusterListStub) ListByUser(context.Context, int64, models.UserRole, int, int) ([]*models.Cluster, int64, error) {
	return nil, 0, nil
}

func TestListAllClustersPaginatesPastFirstPage(t *testing.T) {
	clusters := make([]*models.Cluster, clusterListPageSize+3)
	for i := range clusters {
		clusters[i] = &models.Cluster{ClusterID: int64(i + 1)}
	}
	repo := &clusterListStub{clusters: clusters, failOffset: -1}

	got, err := listAllClusters(context.Background(), repo)
	if err != nil {
		t.Fatalf("listAllClusters returned error: %v", err)
	}
	if len(got) != len(clusters) {
		t.Fatalf("got %d clusters, want %d", len(got), len(clusters))
	}
	if !reflect.DeepEqual(repo.listOffsets, []int{0, clusterListPageSize}) {
		t.Fatalf("list offsets = %v, want [0 %d]", repo.listOffsets, clusterListPageSize)
	}
}

func TestListAllClustersReturnsErrorOnLaterPage(t *testing.T) {
	clusters := make([]*models.Cluster, clusterListPageSize+1)
	repo := &clusterListStub{clusters: clusters, failOffset: clusterListPageSize}

	got, err := listAllClusters(context.Background(), repo)
	if err == nil {
		t.Fatal("listAllClusters returned nil error")
	}
	if got != nil {
		t.Fatalf("clusters = %d, want nil on incomplete listing", len(got))
	}
}

func TestClusterQueueKeepsSingleFlightPerCluster(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := &Collector{
		ctx:               ctx,
		jobsReady:         make(chan struct{}, 1),
		scheduledClusters: make(map[int64]struct{}),
	}
	first := &models.Cluster{ClusterID: 11}
	second := &models.Cluster{ClusterID: 12}

	if !c.enqueueCluster(first) || c.enqueueCluster(first) {
		t.Fatal("duplicate cluster should not be queued")
	}
	if !c.enqueueCluster(second) {
		t.Fatal("second cluster was not queued")
	}
	if got := c.dequeueCluster(); got != first {
		t.Fatalf("first dequeued cluster = %v, want cluster 11", got)
	}
	if c.enqueueCluster(first) {
		t.Fatal("running cluster should remain single-flight")
	}

	c.jobsMu.Lock()
	delete(c.scheduledClusters, first.ClusterID)
	c.jobsMu.Unlock()
	if !c.enqueueCluster(first) {
		t.Fatal("completed cluster should be eligible for a new job")
	}
	if got := c.dequeueCluster(); got != second {
		t.Fatalf("next dequeued cluster = %v, want cluster 12", got)
	}
	if got := c.dequeueCluster(); got != first {
		t.Fatalf("last dequeued cluster = %v, want cluster 11", got)
	}
}

func TestJMXMetricsRemainAvailableWithoutKafkaBrokerMapping(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("kafka_server_brokertopicmetrics_messagesin_total 3\n"))
	}))
	defer server.Close()

	cluster := &models.Cluster{
		ClusterID:       11,
		ClusterName:     "test-cluster",
		JMXExporterURLs: server.URL,
	}
	metrics, available := (&Collector{}).collectJMXMetricsWithBrokerMap(context.Background(), cluster, func() map[string]int {
		return nil
	})
	if !available {
		t.Fatal("JMX exporter was not reported available")
	}
	if len(metrics) == 0 {
		t.Fatal("JMX metrics were not converted")
	}
	if got := metrics[0].Labels["broker_id"]; got != "1" {
		t.Fatalf("fallback broker_id = %q, want 1", got)
	}
}

func TestEvaluateClusterHealthRequiresBothSourcesToFail(t *testing.T) {
	tests := []struct {
		name          string
		adminHealthy  bool
		jmxConfigured bool
		jmxAvailable  bool
		want          models.ClusterHealthStatus
	}{
		{name: "all configured sources available", adminHealthy: true, jmxConfigured: true, jmxAvailable: true, want: models.ClusterHealthHealthy},
		{name: "no jmx configured but kafka available", adminHealthy: true, want: models.ClusterHealthHealthy},
		{name: "only jmx unavailable", adminHealthy: true, jmxConfigured: true, want: models.ClusterHealthDegraded},
		{name: "only kafka unavailable", jmxConfigured: true, jmxAvailable: true, want: models.ClusterHealthDegraded},
		{name: "both sources unavailable", jmxConfigured: true, want: models.ClusterHealthUnhealthy},
		{name: "kafka unavailable without jmx configured", want: models.ClusterHealthDegraded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := evaluateClusterHealth(tt.adminHealthy, tt.jmxConfigured, tt.jmxAvailable); got != tt.want {
				t.Fatalf("evaluateClusterHealth() = %q, want %q", got, tt.want)
			}
		})
	}
}
