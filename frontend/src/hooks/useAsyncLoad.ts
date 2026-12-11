import { useCallback, useEffect, useRef, useState } from 'react'

/**
 * useAsyncLoad 请求序号竞态防护（Task 13.1 / design §6 D5，REQ-D3）。
 *
 * 问题：切换集群/时间范围时多次 load 并发在途，旧响应后到会覆盖新数据。
 * 方案：每次 run() 递增内部序号；仅当 Promise 完成时序号仍是最新才落地状态。
 * 组件卸载后不再 setState（mountedRef 守卫），避免无效更新告警与泄漏。
 */
export interface UseAsyncLoadResult {
  /** 执行一次受保护的异步任务；被更新的后续调用取代时结果仍返回但不落地状态 */
  run: <T>(task: () => Promise<T>) => Promise<T | undefined>
  loading: boolean
  error: string | null
  clearError: () => void
}

export function useAsyncLoad(): UseAsyncLoadResult {
  const seqRef = useRef(0)
  const mountedRef = useRef(true)
  const [state, setState] = useState<{ loading: boolean; error: string | null }>({
    loading: false,
    error: null,
  })

  useEffect(() => {
    mountedRef.current = true // StrictMode 重挂载复位
    return () => {
      mountedRef.current = false
      seqRef.current++ // 使在途结果全部过期
    }
  }, [])

  const run = useCallback(async <T,>(task: () => Promise<T>): Promise<T | undefined> => {
    const seq = ++seqRef.current
    if (mountedRef.current) setState((s) => ({ ...s, loading: true, error: null }))
    try {
      const result = await task()
      if (seq === seqRef.current && mountedRef.current) {
        setState({ loading: false, error: null })
      }
      return result
    } catch (err) {
      if (seq === seqRef.current && mountedRef.current) {
        const message = err instanceof Error ? err.message : String(err)
        setState({ loading: false, error: message })
      }
      throw err
    }
  }, [])

  const clearError = useCallback(() => {
    if (mountedRef.current) setState((s) => ({ ...s, error: null }))
  }, [])

  return { run, loading: state.loading, error: state.error, clearError }
}
