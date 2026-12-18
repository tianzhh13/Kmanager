import axios from './api'

// 巡检报告（P0 巡检模块，2026-12-18）
export interface InspectionReport {
  report_id: number
  report_type: 'quick' | 'deep'
  trigger_type: 'scheduled' | 'manual'
  status: 'running' | 'completed' | 'failed'
  scope: string
  cluster_count: number
  ok_count: number
  warn_count: number
  crit_count: number
  ungraded_count: number
  overall_grade: string
  error_msg?: string
  created_by?: string
  started_at: string
  finished_at?: string
}

export interface InspectionClusterResult {
  id: number
  report_id: number
  cluster_id: number
  cluster_name: string
  score: number
  raw_score: number
  evaluated_weight: number
  coverage: number
  grade: string
  veto_hit: boolean
  veto_items: string
  item_count: number
  evaluated_count: number
}

export interface InspectionItemResult {
  id: number
  report_id: number
  cluster_id: number
  item_key: string
  item_name: string
  dimension: string
  weight: number
  score: number
  level: 'OK' | 'WARN' | 'CRIT' | 'UNEVALUATED'
  veto: boolean
  evidence: string
  reason: string
}

export interface InspectionListResponse {
  reports: InspectionReport[]
  total: number
  page: number
  pageSize: number
  running: boolean
}

export interface InspectionDetailResponse {
  report: InspectionReport
  clusters: InspectionClusterResult[]
}

export const inspectionAPI = {
  list: (params: { page?: number; page_size?: number; type?: string }) =>
    axios.get<InspectionListResponse>('/inspections', { params }),

  detail: (id: number) =>
    axios.get<InspectionDetailResponse>(`/inspections/${id}`),

  clusterItems: (id: number, clusterId: number) =>
    axios.get<{ items: InspectionItemResult[] }>(`/inspections/${id}/clusters/${clusterId}`),

  export: (id: number) =>
    axios.get(`/inspections/${id}/export`, { responseType: 'blob' }),

  trigger: (reportType: 'quick' | 'deep') =>
    axios.post<{ report_id: number; status: string }>('/inspections', { report_type: reportType }),
}