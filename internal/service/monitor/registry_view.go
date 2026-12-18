package monitor

// registry_view.go —— PromQL 注册表只读视图（PromQL 调试面板数据源，2026-12-18）
//
// 背景：V2 白名单迁移后前端不再持有 PromQL 模板，原调试面板的 defaultPromqls
// 收集机制（q() 调用）失效导致面板空白，且 overrides 编辑不再影响实际查询。
// 本接口由服务端按当前集群/broker/topic/group 上下文渲染注册表真实 PromQL，
// 前端只读展示+复制，与服务端实际执行的查询同源（BuildQuery 同一入口）。

import (
	"net/http"
	"sort"
	"strconv"

	"github.com/gin-gonic/gin"
)

// registryEntry 单条注册表视图
type registryEntry struct {
	Key         string   `json:"key"`
	Template    string   `json:"template"`
	Rendered    string   `json:"rendered,omitempty"`
	Kind        string   `json:"kind"`
	RateWindow  string   `json:"rate_window,omitempty"`
	MissingArgs []string `json:"missing_args,omitempty"`
}

// GetPromQLRegistry 只读注册表视图 GET /metrics/promql-registry?cluster_id=&broker=&topic=&group=
// broker 为空或 "all" 时按聚合模式渲染（省略 broker 过滤）；
// 声明了 topic/group 参数但未提供时，该条仅返回模板并标注 missing_args。
func (h *Handler) GetPromQLRegistry(c *gin.Context) {
	clusterStr := c.Query("cluster_id")
	clusterID, err := strconv.ParseInt(clusterStr, 10, 64)
	if err != nil || clusterID < 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid cluster_id"})
		return
	}
	broker := c.Query("broker")
	topic := c.Query("topic")
	group := c.Query("group")

	keys := make([]string, 0, len(Registry))
	for k := range Registry {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	entries := make([]registryEntry, 0, len(keys))
	for _, k := range keys {
		def := Registry[k]
		args := map[string]string{"cluster": clusterStr}
		var missing []string
		for _, at := range def.Args {
			switch at {
			case ArgClusterID:
				// 已注入
			case ArgBrokerID:
				if broker != "" && broker != "all" {
					args["broker"] = broker
				}
			case ArgTopic:
				if topic != "" {
					args["topic"] = topic
				} else {
					missing = append(missing, "topic")
				}
			case ArgGroup:
				if group != "" {
					args["group"] = group
				} else {
					missing = append(missing, "group")
				}
			}
		}
		e := registryEntry{Key: k, Template: def.Template, RateWindow: def.RateWindow}
		switch def.Kind {
		case KindRange:
			e.Kind = "range"
		case KindInstant:
			e.Kind = "instant"
		default:
			e.Kind = "both"
		}
		if len(missing) == 0 {
			if q, err := BuildQuery(k, args); err == nil {
				e.Rendered = q
			}
		} else {
			sort.Strings(missing)
			e.MissingArgs = missing
		}
		entries = append(entries, e)
	}
	c.JSON(http.StatusOK, gin.H{"entries": entries})
}