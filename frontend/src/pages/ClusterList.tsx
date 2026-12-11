import { useEffect, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { Alert, Button, Modal, Form, Input, Select, message, Upload } from 'antd'
import { PlusOutlined, EditOutlined, DeleteOutlined, UploadOutlined } from '@ant-design/icons'
import { useAppDispatch, useAppSelector } from '../store/hooks'
import { fetchClusters, createCluster, updateCluster, deleteCluster, testConnectionForCreate } from '../store/slices/clusterSlice'
import { Cluster, clusterAPI, ClusterWithStats } from '../services/cluster'
import { StatCard, HealthDot, LabelTag, SearchBar } from '../components/bento'
import './ClusterListV2.css'

const ClusterList: React.FC = () => {
  const navigate = useNavigate()
  const dispatch = useAppDispatch()
  const { clusters, total, loading } = useAppSelector((state) => state.clusters)
  const { user } = useAppSelector((state) => state.auth)
  const isSuperAdmin = user?.role === 'super_admin'
  const [isModalVisible, setIsModalVisible] = useState(false)
  const [isEditModal, setIsEditModal] = useState(false)
  const [editingCluster, setEditingCluster] = useState<Cluster | null>(null)
  const [form] = Form.useForm()
  const [page, _setPage] = useState(1)
  const [pageSize] = useState(100)
  const [authType, setAuthType] = useState<string>('none')
  const [testingConnection, setTestingConnection] = useState(false)
  const [keytabFile, setKeytabFile] = useState<File | null>(null)
  const [keytabTempId, setKeytabTempId] = useState<string>('')
  const [uploadingKeytab, setUploadingKeytab] = useState(false)
  const [searchText, setSearchText] = useState('')
  const [statsClusters, setStatsClusters] = useState<ClusterWithStats[]>([])
  const [statsLoading, setStatsLoading] = useState(false)
  const [statsError, setStatsError] = useState(false)

  const loadStats = async () => {
    setStatsLoading(true)
    setStatsError(false)
    try {
      const res = await clusterAPI.listWithStats(page, pageSize)
      setStatsClusters(res.data || [])
    } catch {
      setStatsError(true)
    } finally {
      setStatsLoading(false)
    }
  }

  const loadAllData = () => {
    dispatch(fetchClusters({ page, pageSize }))
    void loadStats()
  }

  useEffect(() => {
    loadAllData()
  }, [dispatch, page, pageSize])

  // 健康态由 Collector 定期写入数据库，轻量刷新集群列表以展示最新状态。
  useEffect(() => {
    const timer = window.setInterval(() => {
      dispatch(fetchClusters({ page, pageSize }))
    }, 30_000)
    return () => window.clearInterval(timer)
  }, [dispatch, page, pageSize])

  const getHealthStatus = (clusterId: number): 'healthy' | 'degraded' | 'unhealthy' | 'unknown' => {
    const cluster = clusters.find(c => c.cluster_id === clusterId)
    const stats = statsClusters.find(c => c.cluster_id === clusterId)
    return cluster?.health_status || stats?.health_status || 'unknown'
  }

  const filteredClusters = clusters.filter(c =>
    !searchText ||
    c.cluster_name.toLowerCase().includes(searchText.toLowerCase()) ||
    c.bootstrap_servers.toLowerCase().includes(searchText.toLowerCase())
  )

  const noneCount = clusters.filter(c => c.auth_type === 'none').length
  const plainCount = clusters.filter(c => c.auth_type === 'plaintext').length
  const scramCount = clusters.filter(c => c.auth_type === 'scram').length
  const kerberosCount = clusters.filter(c => c.auth_type === 'kerberos').length
  const jmxCount = clusters.filter(c => c.jmx_exporter_urls).length

  const authTypeToColor = (type: string): 'green' | 'blue' | 'orange' | 'purple' => {
    if (type === 'none') return 'green'
    if (type === 'plaintext') return 'green'
    if (type === 'scram') return 'blue'
    if (type === 'kerberos') return 'orange'
    return 'purple'
  }

  const buildAuthConfig = (values: any): Record<string, any> | undefined => {
    const authConfig: Record<string, any> = {}
    if (values.auth_type === 'sasl') {
      authConfig.username = values.scram_username
      authConfig.password = values.scram_password
      authConfig.mechanism = values.scram_mechanism || 'PLAIN'
    } else if (values.auth_type === 'kerberos') {
      authConfig.principal = values.kerberos_principal
      authConfig.service_name = values.kerberos_service_name || 'kafka'
      authConfig.krb5_content = values.krb5_content
      if (keytabTempId) {
        authConfig.keytab_temp_id = keytabTempId
      }
    }
    return Object.keys(authConfig).length > 0 ? authConfig : undefined
  }

  const handleKeytabUpload = async (file: File) => {
    setUploadingKeytab(true)
    try {
      const tempId = await clusterAPI.uploadKeytab(file)
      setKeytabTempId(tempId)
      setKeytabFile(file)
      message.success('Keytab 文件上传成功')
    } catch (error: any) {
      message.error(error || 'Keytab 上传失败')
    } finally {
      setUploadingKeytab(false)
    }
    return false
  }

  const handleCreate = async () => {
    try {
      const values = await form.validateFields()
      if (values.auth_type === 'kerberos') {
        if (!keytabTempId) { message.error('请先上传 Keytab 文件'); return }
        if (!values.krb5_content) { message.error('请填写 krb5.conf 配置内容'); return }
      }
      const authConfig = buildAuthConfig(values)
      // 前端 sasl → 后端 plaintext/scram
      const backendAuthType = values.auth_type === 'sasl'
        ? (authConfig?.mechanism === 'PLAIN' ? 'plaintext' : 'scram')
        : values.auth_type
      const testData = {
        cluster_name: values.cluster_name,
        bootstrap_servers: values.bootstrap_servers,
        auth_type: backendAuthType,
        auth_config: authConfig,
      }
      setTestingConnection(true)
      await dispatch(testConnectionForCreate(testData)).unwrap()
      setTestingConnection(false)
      const clusterData = {
        cluster_name: values.cluster_name,
        bootstrap_servers: values.bootstrap_servers,
        auth_type: backendAuthType,
        auth_config: authConfig,
        jmx_exporter_urls: values.jmx_exporter_urls,
        description: values.description,
      }
      await dispatch(createCluster(clusterData)).unwrap()
      message.success('创建成功')
      setIsModalVisible(false)
      form.resetFields()
      setAuthType('none')
      setKeytabFile(null)
	      setKeytabTempId('')
	      dispatch(fetchClusters({ page, pageSize }))
	      void loadStats()

    } catch (error: any) {
      message.error(error || '创建失败')
    } finally {
      setTestingConnection(false)
    }
  }

  const handleEdit = (record: Cluster) => {
    setEditingCluster(record)
    setIsEditModal(true)
    form.setFieldsValue({
      cluster_name: record.cluster_name,
      jmx_exporter_urls: record.jmx_exporter_urls,
      description: record.description,
    })
  }

  const handleUpdate = async () => {
    if (!editingCluster) return
    try {
      const values = await form.validateFields()
      const updateData = {
        cluster_name: values.cluster_name,
        jmx_exporter_urls: values.jmx_exporter_urls,
        description: values.description,
      }
      await dispatch(updateCluster({ id: editingCluster.cluster_id, data: updateData })).unwrap()
      message.success('更新成功')
      setIsEditModal(false)
      setEditingCluster(null)
	      form.resetFields()
	      dispatch(fetchClusters({ page, pageSize }))
	      void loadStats()

    } catch (error: any) {
      message.error(error || '更新失败')
    }
  }

  const handleDelete = (id: number) => {
    Modal.confirm({
      title: '确认删除',
      content: '确定要删除这个集群吗？此操作不可恢复。',
      okText: '确认',
      cancelText: '取消',
      onOk: async () => {
        try {
	          await dispatch(deleteCluster(id)).unwrap()
	          message.success('删除成功')
	          dispatch(fetchClusters({ page, pageSize }))
	          void loadStats()

        } catch (error: any) {
          message.error(error || '删除失败')
        }
      },
    })
  }

  const renderForm = () => {
    if (isEditModal && editingCluster) {
      return (
        <Form form={form} layout="vertical">
          <Form.Item name="cluster_name" label="集群名称" rules={[{ required: true, message: '请输入集群名称' }]}>
            <Input placeholder="例如：生产环境集群" />
          </Form.Item>
          <Form.Item label="Bootstrap Servers">
            <Input value={editingCluster.bootstrap_servers} disabled />
          </Form.Item>
          <Form.Item label="认证类型">
            <Input value={editingCluster.auth_type?.toUpperCase()} disabled />
          </Form.Item>
          <Form.Item name="jmx_exporter_urls" label="JMX Exporter URLs" extra="多个 Broker 的 JMX Exporter 地址，逗号分隔">
            <Input placeholder="例如：http://broker1:7071,http://broker2:7071,http://broker3:7071" />
          </Form.Item>
          <Form.Item name="description" label="描述">
            <Input.TextArea rows={3} placeholder="集群用途说明" />
          </Form.Item>
        </Form>
      )
    }
    return (
      <Form form={form} layout="vertical">
        <Form.Item name="cluster_name" label="集群名称" rules={[{ required: true, message: '请输入集群名称' }]}>
          <Input placeholder="例如：生产环境集群" />
        </Form.Item>
        <Form.Item name="bootstrap_servers" label="Bootstrap Servers" rules={[{ required: true, message: '请输入 Bootstrap Servers' }]}>
          <Input placeholder="例如：kafka1:9092,kafka2:9092,kafka3:9092" />
        </Form.Item>
        <Form.Item name="auth_type" label="认证类型" rules={[{ required: true, message: '请选择认证类型' }]}>
          <Select onChange={(value) => { setAuthType(value); form.setFieldsValue({ auth_type: value }) }}>
            <Select.Option value="none">无认证（NONE）</Select.Option>
            <Select.Option value="sasl">SASL 认证（PLAIN / SCRAM）</Select.Option>
            <Select.Option value="kerberos">Kerberos</Select.Option>
          </Select>
        </Form.Item>
        {authType === 'sasl' && (
          <>
            <Form.Item name="scram_username" label="用户名" rules={[{ required: true, message: '请输入用户名' }]}>
              <Input placeholder="Kafka 用户名" />
            </Form.Item>
            <Form.Item name="scram_password" label="密码" rules={[{ required: true, message: '请输入密码' }]}>
              <Input.Password placeholder="Kafka 密码" />
            </Form.Item>
            <Form.Item name="scram_mechanism" label="SASL 机制" extra="PLAIN: 简单用户名密码；SCRAM-SHA-256/512: 带哈希的安全认证">
              <Select defaultValue="PLAIN">
                <Select.Option value="PLAIN">PLAIN</Select.Option>
                <Select.Option value="SCRAM-SHA-256">SCRAM-SHA-256</Select.Option>
                <Select.Option value="SCRAM-SHA-512">SCRAM-SHA-512</Select.Option>
              </Select>
            </Form.Item>
          </>
        )}
        {authType === 'kerberos' && (
          <>
            <Form.Item name="kerberos_principal" label="Principal" rules={[{ required: true, message: '请输入 Principal' }]} extra="格式：user@REALM 或 user/hostname@REALM">
              <Input placeholder="例如：kafka-client/node01@EXAMPLE.COM" />
            </Form.Item>
            <Form.Item name="kerberos_service_name" label="Service Name">
              <Input placeholder="默认：kafka" defaultValue="kafka" />
            </Form.Item>
            <Form.Item name="krb5_content" label="krb5.conf 配置" rules={[{ required: true, message: '请填写 krb5.conf 配置内容' }]} extra="请粘贴 krb5.conf 文件的完整内容">
              <Input.TextArea rows={10} placeholder={`[libdefaults]\n  default_realm = EXAMPLE.COM\n\n[realms]\n  EXAMPLE.COM = {\n    kdc = kdc.example.com\n  }`} />
            </Form.Item>
            <Form.Item label="Keytab 文件" required>
              <Upload
                beforeUpload={handleKeytabUpload}
                accept=".keytab"
                maxCount={1}
                fileList={keytabFile ? [keytabFile as any] : []}
                onRemove={() => { setKeytabFile(null); setKeytabTempId('') }}
              >
                <Button icon={<UploadOutlined />} loading={uploadingKeytab}>
                  {uploadingKeytab ? '上传中...' : '选择 Keytab 文件'}
                </Button>
              </Upload>
              {keytabTempId && <span style={{ marginLeft: 8, color: 'var(--color-success)', fontSize: 12 }}>已上传</span>}
            </Form.Item>
          </>
        )}
        <Form.Item name="jmx_exporter_urls" label="JMX Exporter URLs" extra="多个 Broker 的 JMX Exporter 地址，逗号分隔">
          <Input placeholder="例如：http://broker1:7071,http://broker2:7071,http://broker3:7071" />
        </Form.Item>
        <Form.Item name="description" label="描述">
          <Input.TextArea rows={3} placeholder="集群用途说明" />
        </Form.Item>
      </Form>
    )
  }

  return (
    <div>
      <div className="page-header">
        <div className="page-header-row">
          <div>
            <h1>集群管理</h1>
            <div className="page-accent-line" />
          </div>
          {isSuperAdmin && (
            <Button type="primary" icon={<PlusOutlined />} onClick={() => setIsModalVisible(true)}>
              创建集群
            </Button>
          )}
        </div>
      </div>

      {statsError && (
        <Alert
          type="error"
          showIcon
          style={{ marginBottom: 16 }}
          message="集群实时统计加载失败"
          description="集群基本信息仍可用；Broker、Topic 数量和健康状态暂时未知。"
          action={<Button size="small" loading={statsLoading} onClick={() => void loadStats()}>重试</Button>}
        />
      )}

      {/* Stat cards */}
      <div style={{ display: 'grid', gridTemplateColumns: 'repeat(6, 1fr)', gap: 16, marginBottom: 20 }}>
        <StatCard label="CLUSTER TOTAL" value={total} />
        <StatCard label="NONE" value={noneCount} subtitle="无认证" />
        <StatCard label="PLAIN" value={plainCount} subtitle="SASL/PLAIN" />
        <StatCard label="SCRAM" value={scramCount} subtitle="SHA-256 / SHA-512" />
        <StatCard label="KERBEROS" value={kerberosCount} subtitle="GSSAPI auth" />
        <StatCard label="JMX CONFIGURED" value={`${jmxCount}/${total}`} valueColor={jmxCount === total ? '#10b981' : undefined} />
      </div>

      {/* Search */}
      <div style={{ display: 'flex', gap: 12, marginBottom: 20 }}>
        <SearchBar value={searchText} onChange={setSearchText} placeholder="搜索集群名称或服务器地址..." />
      </div>

      {/* Card Grid */}
      <div className="cluster-card-grid">
        {filteredClusters.map(cluster => {
          const health = getHealthStatus(cluster.cluster_id)
          const stats = statsClusters.find(c => c.cluster_id === cluster.cluster_id)
          const hasJMX = !!cluster.jmx_exporter_urls
          const healthLabel = health === 'healthy' ? 'HEALTHY' : health === 'degraded' ? 'DEGRADED' : health === 'unhealthy' ? 'UNREACHABLE' : 'UNKNOWN'
          const healthColor = health === 'healthy' ? 'green' : health === 'degraded' ? 'orange' : health === 'unhealthy' ? 'red' : 'neutral'
          const isError = health === 'unhealthy'
          return (
            <div key={cluster.cluster_id} className={`cluster-bento-card${isError ? ' cluster-bento-card--error' : ''}`} style={{ cursor: 'pointer' }} onClick={() => navigate(`/clusters/topics?clusterId=${cluster.cluster_id}`)}>
              <div className="cluster-bento-card-inner">
                {/* Header: health dot + name + tags */}
                <div className="cluster-card-header">
                  <HealthDot status={health} />
                  <span className="cluster-card-name">{cluster.cluster_name}</span>
                </div>
	                <div className="cluster-card-tags">
	                  <LabelTag
	                    text={healthLabel}
	                    color={healthColor}
	                  />
                  <LabelTag
                    text={cluster.status === 'active' ? 'ENABLED' : 'DISABLED'}
                    color={cluster.status === 'active' ? 'neutral' : 'orange'}
                  />
                  <LabelTag
                    text={cluster.auth_type === 'none' ? 'NONE' : cluster.auth_type === 'plaintext' ? 'PLAIN' : cluster.auth_type?.toUpperCase() || 'NONE'}
                    color={authTypeToColor(cluster.auth_type)}
                  />
                </div>
                {/* Bootstrap servers */}
                <div className="cluster-card-servers text-mono">
                  {cluster.bootstrap_servers}
                </div>
                {/* Stats footer: Brokers / Topics / JMX */}
                <div className="cluster-card-stats">
                  <div className="cluster-card-stat">
                    <div className="cluster-card-stat-value">{statsLoading ? '…' : stats?.broker_count ?? '—'}</div>
                    <div className="cluster-card-stat-label">Brokers</div>
                  </div>
                  <div className="cluster-card-stat">
                    <div className="cluster-card-stat-value">{statsLoading ? '…' : stats?.topic_count ?? '—'}</div>
                    <div className="cluster-card-stat-label">Topics</div>
                  </div>
                  <div className="cluster-card-stat">
                    <div className={`cluster-card-stat-value${hasJMX ? ' cluster-card-stat-value--success' : ''}`}>{hasJMX ? 'JMX' : '—'}</div>
                    <div className="cluster-card-stat-label">{hasJMX ? 'Ready' : 'N/A'}</div>
                  </div>
                </div>
                {/* Action buttons */}
                <div className="cluster-card-footer" onClick={(e) => e.stopPropagation()}>
                  {isSuperAdmin && (
                    <div className="cluster-card-actions">
                      <button className="bento-action-btn" onClick={() => handleEdit(cluster)}>
                        <EditOutlined /> 编辑
                      </button>
                      <button className="bento-action-btn bento-action-btn--danger" onClick={() => handleDelete(cluster.cluster_id)}>
                        <DeleteOutlined /> 删除
                      </button>
                    </div>
                  )}
                  <button className="bento-action-btn bento-action-btn--brand" onClick={() => window.open(`/clusters/topics?clusterId=${cluster.cluster_id}`, '_self')}>
                    Topic
                  </button>
                  <button className="bento-action-btn" onClick={() => window.open(`/clusters/monitor?clusterId=${cluster.cluster_id}`, '_self')}>
                    监控
                  </button>
                </div>
              </div>
            </div>
          )
        })}
        {filteredClusters.length === 0 && !loading && (
          <div style={{ gridColumn: '1 / -1', textAlign: 'center', padding: 48, color: 'var(--text-3)' }}>
            暂无集群数据
          </div>
        )}
      </div>

      {/* Create Modal */}
      <Modal
        title="创建集群"
        open={isModalVisible}
        onOk={handleCreate}
        onCancel={() => {
          if (keytabTempId) {
            clusterAPI.deleteTempKeytab(keytabTempId).catch(() => {})
          }
          setIsModalVisible(false)
          form.resetFields()
          setAuthType('none')
          setKeytabFile(null)
          setKeytabTempId('')
        }}
        confirmLoading={testingConnection}
        okText="创建"
        cancelText="取消"
        width={700}
      >
        {renderForm()}
        <div style={{ marginTop: 16, padding: '10px 12px', background: 'var(--color-info-bg)', borderRadius: 'var(--radius-md)', fontSize: 13, color: 'var(--text-secondary)' }}>
          创建前会自动测试 Kafka 集群连接，只有连接成功才能创建。
        </div>
      </Modal>

      {/* Edit Modal */}
      <Modal
        title="编辑集群"
        open={isEditModal}
        onOk={handleUpdate}
        onCancel={() => {
          setIsEditModal(false)
          setEditingCluster(null)
          form.resetFields()
          setAuthType('none')
          setKeytabFile(null)
          setKeytabTempId('')
        }}
        okText="更新"
        cancelText="取消"
        width={700}
      >
        {renderForm()}
        <div style={{ marginTop: 16, padding: '10px 12px', background: 'var(--color-warning-bg)', borderRadius: 'var(--radius-md)', fontSize: 13, color: 'var(--text-secondary)' }}>
          Bootstrap Servers 和认证配置创建后不可修改。
        </div>
      </Modal>
    </div>
  )
}

export default ClusterList
