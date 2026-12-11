import { useCallback, useEffect, useRef, useState } from 'react'

/**
 * useAutoRefresh 定时自动刷新（Task 13.1 / design §6 D5，REQ-D4）。
 *
 * - intervalMs 周期触发 fnRef 最新引用（闭包不过期）；
 * - document.visibilityState === 'hidden' 时暂停轮询，回到可见立即恢复并补刷一次；
 * - enabled=false 完全停用；
 * - lastUpdatedAt 记录最近一次成功时间戳，供页面渲染「数据新鲜度」标注。
 */
export interface UseAutoRefreshOptions {
  enabled?: boolean
  intervalMs?: number
}

export function useAutoRefresh(
  fn: () => void | Promise<unknown>,
  { enabled = true, intervalMs = 60_000 }: UseAutoRefreshOptions = {}
) {
  const fnRef = useRef(fn)
  fnRef.current = fn
  const [lastUpdatedAt, setLastUpdatedAt] = useState<number | null>(null)
  const timerRef = useRef<number | undefined>(undefined)

  const tick = useCallback(() => {
    void Promise.resolve(fnRef.current())
      .then(() => setLastUpdatedAt(Date.now()))
      .catch(() => {
        /* 错误由 fn 内部状态处理；失败也推进下一轮 */
        setLastUpdatedAt((t) => t)
      })
  }, [])

  useEffect(() => {
    if (!enabled || intervalMs <= 0) return

    let running = false
    const start = () => {
      if (running) return
      running = true
      timerRef.current = window.setInterval(tick, intervalMs)
    }
    const stop = () => {
      if (!running) return
      running = false
      window.clearInterval(timerRef.current)
      timerRef.current = undefined
    }
    const onVisibility = () => {
      if (document.visibilityState === 'hidden') {
        stop()
      } else {
        start()
        tick() // 回到前台立即补一次，消除整段空窗
      }
    }

    if (document.visibilityState !== 'hidden') start()
    document.addEventListener('visibilitychange', onVisibility)
    return () => {
      stop()
      document.removeEventListener('visibilitychange', onVisibility)
    }
  }, [enabled, intervalMs, tick])

  return { lastUpdatedAt, refreshNow: tick }
}
