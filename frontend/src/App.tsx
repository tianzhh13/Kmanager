import { Routes, Route, Navigate } from 'react-router-dom'
import { lazy, Suspense, useEffect } from 'react'
import { Spin } from 'antd'
import { useAppSelector, useAppDispatch } from './store/hooks'
import { checkAuth } from './store/slices/authSlice'
import Layout from './components/Layout'
import ErrorBoundary from './components/ErrorBoundary'

// 懒加载页面组件
const Login = lazy(() => import('./pages/Login'))
const Dashboard = lazy(() => import('./pages/Dashboard'))
const ClusterList = lazy(() => import('./pages/ClusterList'))
const TopicList = lazy(() => import('./pages/TopicList'))
const ACLList = lazy(() => import('./pages/ACLList'))
const AuditLog = lazy(() => import('./pages/AuditLog'))
const UserManagement = lazy(() => import('./pages/UserManagement'))
const HostMapping = lazy(() => import('./pages/HostMapping'))
const TicketCenter = lazy(() => import('./pages/TicketCenter'))
const TicketCreate = lazy(() => import('./pages/TicketCreate'))
const InspectionReport = lazy(() => import('./pages/InspectionReport'))

// 集群管理相关子页面（作为二级路由，也保持独立路由兼容）
const ClusterTopics = lazy(() => import('./pages/ClusterTopics'))
const ClusterACLs = lazy(() => import('./pages/ClusterACLs'))
const ClusterMonitor = lazy(() => import('./pages/ClusterMonitor'))
const ConsumerGroups = lazy(() => import('./pages/ConsumerGroups'))

// 懒加载 fallback
const LazyFallback = () => (
  <div style={{ display: 'flex', justifyContent: 'center', alignItems: 'center', height: '100%', minHeight: 200 }}>
    <Spin size="large" />
  </div>
)

// 路由权限守卫
const RequireRole: React.FC<{ allowedRoles: string[]; children: React.ReactNode }> = ({ allowedRoles, children }) => {
  const { user } = useAppSelector((state) => state.auth)
  if (!user || !allowedRoles.includes(user.role)) {
    return <Navigate to="/clusters" replace />
  }
  return <>{children}</>
}

function App() {
  const { isAuthenticated, initialized } = useAppSelector((state) => state.auth)
  const dispatch = useAppDispatch()

  useEffect(() => {
    if (!initialized) {
      dispatch(checkAuth())
    }
  }, [dispatch, initialized])

  return (
    <ErrorBoundary>
      <Suspense fallback={<LazyFallback />}>
        <Routes>
          <Route path="/login" element={<Login />} />
          <Route
            path="/*"
            element={
              !initialized ? (
                <LazyFallback />
              ) : isAuthenticated ? (
                <Layout>
                  <Routes>
                    <Route path="/" element={<Navigate to="/dashboard" replace />} />
                    <Route path="/dashboard" element={<Dashboard />} />
                    {/* 集群管理及其二级页面 */}
                    <Route path="/clusters" element={
                      <RequireRole allowedRoles={['super_admin', 'cluster_admin', 'normal_user']}>
                        <ClusterList />
                      </RequireRole>
                    } />
                    <Route path="/clusters/topics" element={
                      <RequireRole allowedRoles={['super_admin', 'cluster_admin', 'normal_user']}>
                        <ClusterTopics />
                      </RequireRole>
                    } />
                    <Route path="/clusters/acls" element={
                      <RequireRole allowedRoles={['super_admin', 'cluster_admin']}>
                        <ClusterACLs />
                      </RequireRole>
                    } />
                    <Route path="/clusters/monitor" element={
                      <RequireRole allowedRoles={['super_admin', 'cluster_admin', 'normal_user']}>
                        <ClusterMonitor />
                      </RequireRole>
                    } />
                    <Route path="/clusters/consumer-groups" element={
                      <RequireRole allowedRoles={['super_admin', 'cluster_admin', 'normal_user']}>
                        <ConsumerGroups />
                      </RequireRole>
                    } />
                    {/* 保留独立路由兼容（旧链接仍然可用，跳转到新页面时携带 clusterId 参数） */}
                    <Route path="/topics" element={<TopicList />} />
                    <Route path="/acls" element={
                      <RequireRole allowedRoles={['super_admin']}>
                        <ACLList />
                      </RequireRole>
                    } />
                    <Route path="/audit-logs" element={
                      <RequireRole allowedRoles={['super_admin', 'cluster_admin']}>
                        <AuditLog />
                      </RequireRole>
                    } />
                    <Route path="/inspections" element={
                      <RequireRole allowedRoles={['super_admin', 'cluster_admin']}>
                        <InspectionReport />
                      </RequireRole>
                    } />
                    <Route path="/users" element={
                      <RequireRole allowedRoles={['super_admin']}>
                        <UserManagement />
                      </RequireRole>
                    } />
                    <Route path="/host-mappings" element={
                      <RequireRole allowedRoles={['super_admin']}>
                        <HostMapping />
                      </RequireRole>
                    } />
                    {/* 工单中心（所有角色可访问，服务端按角色控制数据范围） */}
                    <Route path="/tickets" element={
                      <RequireRole allowedRoles={['super_admin', 'cluster_admin', 'normal_user']}>
                        <TicketCenter />
                      </RequireRole>
                    } />
                    <Route path="/tickets/create" element={
                      <RequireRole allowedRoles={['super_admin', 'cluster_admin', 'normal_user']}>
                        <TicketCreate />
                      </RequireRole>
                    } />
                  </Routes>
                </Layout>
              ) : (
                <Navigate to="/login" replace />
              )
            }
          />
        </Routes>
      </Suspense>
    </ErrorBoundary>
  )
}

export default App