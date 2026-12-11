import { useCallback, useEffect, useRef, useState } from 'react'
import { message } from 'antd'
import { clusterAPI } from '../services/cluster'
import { metricsAPI, ClusterMetricsResponse } from '../services/metrics'
import { useAsyncLoad } from './useAsyncLoad'

interface ClusterOptionFromApi {
  cluster_id: number
  cluster_name: string
}

export interface ClusterOption {
  cluster_id: number
  cluster_name: string
}

/**
 * useClusterMetrics Monitor.tsx / ClusterMonitor.tsx 双入口共享逻辑抽取
 * （Task 13.2 / design §6 D5——不合并入口，只消除重复数据层）。
 *
 * 提供：集群列表加载与初始选中（URL clusterId 优先）、监控数据加载
 * （useAsyncLoad 竞态防护）、手动重载。tab/路由参数语义由调用方各自处理。
 */
export function useClusterMetrics(preferredClusterId?: string | null) {
  const [clusters, setClusters] = useState<ClusterOption[]>([])
  const [selectedCluster, setSelectedCluster] = useState<ClusterOption | null>(null)
  const [metrics, setMetrics] = useState<ClusterMetricsResponse | null>(null)
  const { run, loading: metricsLoading, error: metricsError } = useAsyncLoad()
  const preferredRef = useRef(preferredClusterId)
  preferredRef.current = preferredClusterId

  useEffect(() => {
    let active = true
    const loadClusters = async () => {
      try {
        const res = await clusterAPI.list(1, 100)
        if (!active) return
        const list = (res.data || []) as ClusterOptionFromApi[]
        setClusters(list)
        if (list.length > 0) {
          const clusterIdParam = preferredRef.current
          if (clusterIdParam) {
            const target = list.find((c) => c.cluster_id === parseInt(clusterIdParam))
            setSelectedCluster(target || list[0])
          } else {
            setSelectedCluster(list[0])
          }
        }
      } catch {
        if (active) message.error('加载集群列表失败')
      }
    }
    loadClusters()
    return () => {
      active = false
    }
  }, [])

  const reloadMetrics = useCallback(async () => {
    if (!selectedCluster) return
    try {
      // metricsAPI.getClusterMetrics 返回 AxiosResponse<ClusterMetricsResponse>，无 .data 包装
      const res = await run(() => metricsAPI.getClusterMetrics(selectedCluster.cluster_id))
      if (res) setMetrics(res.data as ClusterMetricsResponse)
    } catch {
      message.error('加载监控数据失败')
    }
  }, [selectedCluster?.cluster_id, run])

  useEffect(() => {
    if (selectedCluster) void reloadMetrics()
  }, [reloadMetrics])

  return {
    clusters,
    selectedCluster,
    setSelectedCluster,
    metrics,
    metricsLoading,
    metricsError,
    reloadMetrics,
  }
}
