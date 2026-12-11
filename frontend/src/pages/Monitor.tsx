import { useState, useEffect } from 'react'
import { useSearchParams } from 'react-router-dom'
import { Spin } from 'antd'
import { Dayjs } from 'dayjs'
import dayjs from 'dayjs'
import { useClusterMetrics } from '../hooks/useClusterMetrics'
import { useAutoRefresh } from '../hooks/useAutoRefresh'
import ClusterOverview from './monitor/ClusterOverview'
import BrokerMonitor from './monitor/BrokerMonitor'
import TopicMonitor from './monitor/TopicMonitor'
import MonitorControls from './monitor/MonitorControls'

const Monitor: React.FC = () => {
	  const [searchParams, setSearchParams] = useSearchParams()
	  // Task 13.2：集群列表/选中/监控数据加载收敛到共享 hook（竞态防护由 useAsyncLoad 提供）
	  const {
	    clusters,
	    selectedCluster,
	    setSelectedCluster,
	    metrics,
	    metricsLoading: loading,
	    reloadMetrics,
	  } = useClusterMetrics(searchParams.get('clusterId'))

	  const [timeRange, setTimeRange] = useState<'quick' | 'custom'>('quick')
	  const [quickRange, setQuickRange] = useState<string>('1h')
	  const [customRange, setCustomRange] = useState<[Dayjs, Dayjs] | null>(null)

	  // 从 URL 参数获取 topicName 和 consumerGroup
	  const topicNameParam = searchParams.get('topicName')
	  const consumerGroupParam = searchParams.get('consumerGroup')

	  // tab 从 URL 派生，保证 URL 与展示始终一致
	  const tabParam = searchParams.get('tab')
	  const activeTab = tabParam && ['overview', 'broker', 'topic'].includes(tabParam) ? tabParam : 'overview'

	  const setActiveTab = (tab: string) => {
	    const params = new URLSearchParams(searchParams)
	    params.set('tab', tab)
	    // 切换到非 topic 标签时，清除 topicName/consumerGroup 参数
	    if (tab !== 'topic') {
	      params.delete('topicName')
	      params.delete('consumerGroup')
	    }
	    setSearchParams(params, { replace: true })
	  }

	  useEffect(() => {
	    const params = new URLSearchParams(searchParams)
	    if (selectedCluster) {
	      params.set('clusterId', String(selectedCluster.cluster_id))
	      setSearchParams(params, { replace: true })
	    }
	    // eslint-disable-next-line react-hooks/exhaustive-deps
	  }, [selectedCluster?.cluster_id])

	  // Task 13.1：60s 自动刷新（页面隐藏暂停），数据新鲜度标注展示于控制区旁
	  const { lastUpdatedAt } = useAutoRefresh(reloadMetrics, { enabled: Boolean(selectedCluster) })

	  const tabs = [
    { key: 'overview', label: '集群概览' },
    { key: 'broker', label: 'Broker 监控' },
    { key: 'topic', label: 'Topic 监控' },
  ]

  return (
    <div>
      {/* Header with controls inline */}
      <div className="page-header">
        <div className="page-header-row">
          <div>
            <h1>监控中心</h1>
            <div className="page-accent-line" />
            {/* Task 13.1 数据新鲜度标注（REQ-D4） */}
            {lastUpdatedAt && (
              <span style={{ fontSize: 12, color: 'var(--text-3)' }}>
                更新于 {dayjs(lastUpdatedAt).format('HH:mm:ss')} · 每 60s 自动刷新
              </span>
            )}
          </div>
          <MonitorControls
            selectedCluster={selectedCluster?.cluster_id}
            onClusterChange={(clusterId) => {
              const cluster = clusters.find(c => c.cluster_id === clusterId)
              setSelectedCluster(cluster || null)
            }}
            clusters={clusters}
            timeRange={timeRange}
            onTimeRangeChange={setTimeRange}
            quickRange={quickRange}
            onQuickRangeChange={setQuickRange}
            customRange={customRange}
            onCustomRangeChange={setCustomRange}
          />
        </div>
      </div>

      {/* Custom tabs */}
      <div style={{ display: 'flex', gap: 4, marginBottom: 20 }}>
        {tabs.map(tab => (
          <button
            key={tab.key}
            className={`bento-action-btn${activeTab === tab.key ? ' bento-pagination-btn--active' : ''}`}
            style={{
              padding: '8px 20px',
              fontSize: 13,
              fontWeight: activeTab === tab.key ? 700 : 500,
              background: activeTab === tab.key ? 'var(--brand)' : 'var(--card)',
              color: activeTab === tab.key ? '#fff' : 'var(--text-2)',
              border: activeTab === tab.key ? 'none' : '1px solid var(--border)',
              borderRadius: 10,
            }}
onClick={() => setActiveTab(tab.key)}>
	            {tab.label}
          </button>
        ))}
      </div>

      {/* Tab content */}
      <Spin spinning={loading}>
        {activeTab === 'overview' && selectedCluster && (
          <ClusterOverview
            cluster={selectedCluster}
            timeRange={timeRange}
            quickRange={quickRange}
            customRange={customRange}
            metrics={metrics}
            jmxAvailable={metrics?.jmx_exporter_available ?? false}
          />
        )}
        {activeTab === 'broker' && selectedCluster && (
          <BrokerMonitor
            cluster={selectedCluster}
            timeRange={timeRange}
            quickRange={quickRange}
            customRange={customRange}
            activeTab={activeTab}
            jmxAvailable={metrics?.jmx_exporter_available ?? false}
          />
        )}
        {activeTab === 'topic' && selectedCluster && (
          <TopicMonitor
            cluster={selectedCluster}
            timeRange={timeRange}
            quickRange={quickRange}
            customRange={customRange}
            metrics={metrics}
            activeTab={activeTab}
            jmxAvailable={metrics?.jmx_exporter_available ?? false}
            initialTopic={topicNameParam}
            initialConsumerGroup={consumerGroupParam}
          />
        )}
      </Spin>
    </div>
  )
}

export default Monitor
