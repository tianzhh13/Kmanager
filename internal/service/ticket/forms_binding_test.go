package ticket

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

// 验证 gin 绑定 json.RawMessage 时批量 form 的 items 完整保留
// （问题排查：审批详情显示空白，先实证后端数据链路）
func TestSubmitRequestBindingPreservesItems(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	var captured string
	r.POST("/tickets", func(c *gin.Context) {
		var req SubmitRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			t.Fatalf("bind failed: %v", err)
		}
		captured = string(req.Form)
		c.Status(http.StatusOK)
	})

	body := `{"type":"topic_create","cluster_id":1,"form":{"items":[` +
		`{"topic_name":"trade.ods.order-created","partitions":6,"replication_factor":3,"retention_days":3,"business_desc":"订单事件流"},` +
		`{"topic_name":"trade.ods.order-paid","partitions":6,"replication_factor":3,"retention_days":0,"business_desc":"支付事件流"}]}}`
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/tickets", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)

	// 模拟存储与读回：Form 原样存 text，前端 JSON.parse 后应拿到 items
	var stored map[string]json.RawMessage
	if err := json.Unmarshal([]byte(captured), &stored); err != nil {
		t.Fatalf("stored form is not valid JSON: %v\nform=%s", err, captured)
	}
	rawItems, ok := stored["items"]
	if !ok {
		t.Fatalf("items key missing in stored form: %s", captured)
	}
	var items []map[string]any
	if err := json.Unmarshal(rawItems, &items); err != nil {
		t.Fatalf("items is not an array: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("expected 2 items, got %d", len(items))
	}
	if items[0]["topic_name"] != "trade.ods.order-created" || items[1]["business_desc"] != "支付事件流" {
		t.Fatalf("item content corrupted: %+v", items)
	}

	// 再验证 Parse + IsBatch
	form, err := ParseTopicCreateForm(captured)
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}
	if !form.IsBatch() || len(form.Items) != 2 {
		t.Fatalf("IsBatch=%v items=%d", form.IsBatch(), len(form.Items))
	}
}

// 验证规范化 Marshal 往返：Parse 后重新 Marshal 的 JSON 与原始语义一致
func TestBatchFormNormalizedMarshal(t *testing.T) {
	raw := `{"items":[{"topic_name":"a.b","partitions":6,"replication_factor":3,"retention_days":3,"business_desc":"测试"}]}`
	form, err := ParseTopicCreateForm(raw)
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}
	out, err := json.Marshal(form)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	round, err := ParseTopicCreateForm(string(out))
	if err != nil {
		t.Fatalf("re-parse failed: %v\njson=%s", err, out)
	}
	if !round.IsBatch() || round.Items[0].TopicName != "a.b" || round.Items[0].BusinessDesc != "测试" {
		t.Fatalf("round trip corrupted: %s", out)
	}
}

// 验证批量权限表单：解析、模式固化为 auto、条目校验与展开
func TestPermissionBatchFormParseAndExpand(t *testing.T) {
	raw := `{"mechanism":"SCRAM-SHA-512","items":[
		{"username":"risk-engine","permission":"read_write","topics":["trade.ods.a","trade.ods.b"],"topic_pattern":"prefixed","group_prefix":"risk-","extras":["describeconfigs"]},
		{"username":"pay-api","permission":"write","topics":["pay.event"],"topic_pattern":"literal","group_prefix":""}
	]}`
	form, err := ParsePermissionGrantForm(raw)
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}
	if !form.IsBatch() || form.Mode != ModeAuto {
		t.Fatalf("IsBatch=%v mode=%q", form.IsBatch(), form.Mode)
	}
	if form.Mechanism != "SCRAM-SHA-512" {
		t.Fatalf("mechanism corrupted: %q", form.Mechanism)
	}
	items := form.BatchItems()
	if len(items) != 2 || items[0].Username != "risk-engine" || items[1].Username != "pay-api" {
		t.Fatalf("items corrupted: %+v", items)
	}

	// 展开校验：read_write + describeconfigs 用户每 topic 4 ops
	//（read / write / describe 只授予一次 / describeconfigs），2 topic = 8，group 1 条 = 9
	riskRules := items[0].ExpandACLs()
	if len(riskRules) != 2*4+1 {
		t.Fatalf("risk-engine rules = %d, want 9: %+v", len(riskRules), riskRules)
	}
	// describe 不得重复授予
	describeCount := 0
	for _, r := range riskRules {
		if r.ResourceType == "topic" && r.Operation == "describe" {
			describeCount++
		}
	}
	if describeCount != 2 { // 每个 topic 一条
		t.Fatalf("topic describe rules = %d, want 2 (one per topic): %+v", describeCount, riskRules)
	}
	payRules := items[1].ExpandACLs()
	if len(payRules) != 1*2 {
		t.Fatalf("pay-api rules = %d, want 2: %+v", len(payRules), payRules)
	}
	hasGroup := false
	for _, r := range payRules {
		if r.ResourceType == "group" {
			hasGroup = true
		}
	}
	if hasGroup {
		t.Fatalf("write-only user should not have group rules: %+v", payRules)
	}
	if items[0].Principal() != "User:risk-engine" {
		t.Fatalf("principal = %q", items[0].Principal())
	}

	// Marshal 往返（Submit 规范化存储路径）
	out, err := json.Marshal(form)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	round, err := ParsePermissionGrantForm(string(out))
	if err != nil {
		t.Fatalf("re-parse failed: %v\njson=%s", err, out)
	}
	if !round.IsBatch() || len(round.Items) != 2 || round.Items[0].GroupPrefix != "risk-" {
		t.Fatalf("round trip corrupted: %s", out)
	}
}

// 验证批量权限表单的用户重复校验
func TestPermissionBatchFormRejectsDuplicateUser(t *testing.T) {
	raw := `{"items":[
		{"username":"dup-user","permission":"write","topics":["a"]},
		{"username":"dup-user","permission":"read","topics":["b"],"group_prefix":"g-"}
	]}`
	if _, err := ParsePermissionGrantForm(raw); err == nil {
		t.Fatal("expected duplicate user error, got nil")
	}
}

// 验证批量权限表单读权限必须有消费组前缀
func TestPermissionBatchFormRequiresGroupPrefixOnRead(t *testing.T) {
	raw := `{"items":[{"username":"reader","permission":"read","topics":["a"],"group_prefix":""}]}`
	if _, err := ParsePermissionGrantForm(raw); err == nil {
		t.Fatal("expected group prefix required error, got nil")
	}
}

// 验证凭证 JSON 解码兼容新旧格式
func TestDecodeCredentialJSON(t *testing.T) {
	// 新格式：数组
	arr := `[{"username":"u1","password":"p1","mechanism":"SCRAM-SHA-256"},{"username":"u2","password":"p2","mechanism":"SCRAM-SHA-512"}]`
	creds := decodeCredentialJSON(arr)
	if len(creds) != 2 || creds[1].Username != "u2" {
		t.Fatalf("array decode failed: %+v", creds)
	}
	// 旧格式：单个对象
	single := `{"username":"u1","password":"p1","mechanism":"SCRAM-SHA-256"}`
	creds = decodeCredentialJSON(single)
	if len(creds) != 1 || creds[0].Username != "u1" {
		t.Fatalf("single decode failed: %+v", creds)
	}
}
