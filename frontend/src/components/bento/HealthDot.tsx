import React from 'react'

// 健康态：healthy(正常) | degraded(降级-单一方异常) | unhealthy(异常-双方都不通) | unknown(未知)
export type HealthStatus = 'healthy' | 'degraded' | 'unhealthy' | 'unknown'

export interface HealthDotProps {
  status: HealthStatus
  pulse?: boolean
  className?: string
  style?: React.CSSProperties
}

const HealthDot: React.FC<HealthDotProps> = ({
  status,
  pulse = true,
  className = '',
  style,
}) => {
  // 映射到现有的 CSS 类名
  const cssStatus = status === 'unhealthy' ? 'error' : status === 'degraded' ? 'warning' : status
  const classes = [
    'bento-health-dot',
    `bento-health-dot--${cssStatus}`,
    !pulse && 'bento-health-dot--no-pulse',
    className,
  ].filter(Boolean).join(' ')

  return <span className={classes} style={style} />
}

export default HealthDot
