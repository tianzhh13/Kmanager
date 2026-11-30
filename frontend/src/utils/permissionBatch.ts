// 权限批量导入共享工具：申请权限工单（TicketCreate）使用。
// CSV 每行 = 一个用户的一组权限；用户存在则仅授权、不存在则工单执行时自动新建
import { readCSVFileAsText } from './topicBatch'

// 批量导入 CSV 固定格式（列顺序固定，首行为表头；UTF-8 BOM 保证 Excel 打开中文不乱码）
// topics 列用分号分隔多个 topic；permission: read/write/read_write；
// topic_pattern: literal/prefixed；extras: describeconfigs/group_describe，分号分隔
export const PERMISSION_CSV_TEMPLATE =
  '\ufeffusername,permission,topics,topic_pattern,group_prefix,extras\n' +
  'risk-engine,read_write,trade.ods.order-created;trade.ods.order-paid,prefixed,risk-,describeconfigs\n' +
  'pay-api,write,pay.event.created,literal,,\n'

// 单次批量导入最大行数（与后端 MaxPermissionBatchItems 一致）
export const MAX_PERMISSION_BATCH_ROWS = 100

export const TOPIC_NAME_REGEX = /^[a-zA-Z0-9._-]{1,249}$/
const USERNAME_REGEX = /^[a-zA-Z0-9_-]{1,128}$/
const GROUP_NAME_REGEX = /^[a-zA-Z0-9_-]{1,200}$/

const VALID_PERMISSIONS = ['read', 'write', 'read_write']
const VALID_PATTERNS = ['literal', 'prefixed']
const VALID_EXTRAS = ['describeconfigs', 'group_describe']

// 批量导入行（含校验结果）
export interface PermissionBatchRow {
  line: number
  username: string
  permission: 'read' | 'write' | 'read_write'
  topics: string[]
  topic_pattern: 'literal' | 'prefixed'
  group_prefix: string
  extras: string[]
  errors: string[]
}

const hasRead = (p: string) => p === 'read' || p === 'read_write'

// 解析单行 CSV（与 topicBatch 相同的引号规则）
function parseCSVLine(line: string): string[] {
  const fields: string[] = []
  let current = ''
  let inQuotes = false
  for (let i = 0; i < line.length; i++) {
    const ch = line[i]
    if (inQuotes) {
      if (ch === '"') {
        if (line[i + 1] === '"') {
          current += '"'
          i++
        } else {
          inQuotes = false
        }
      } else {
        current += ch
      }
    } else if (ch === '"') {
      inQuotes = true
    } else if (ch === ',') {
      fields.push(current)
      current = ''
    } else {
      current += ch
    }
  }
  fields.push(current)
  return fields.map(f => f.trim())
}

// 校验单行（与后端 validatePermissionGrantItem 规则一致）
function validateRow(fields: string[], line: number, seenUsers: Set<string>): PermissionBatchRow {
  const [username, permission, topicsRaw, patternRaw, groupPrefix, extrasRaw] = fields.map(f => f.trim())
  const topics = topicsRaw.split(';').map(t => t.trim()).filter(t => t !== '')
  const extras = extrasRaw.split(';').map(t => t.trim()).filter(t => t !== '')
  const permissionLower = permission.toLowerCase()
  const pattern = patternRaw.toLowerCase() || 'literal'
  const errors: string[] = []

  if (!USERNAME_REGEX.test(username)) errors.push('用户名不合法')
  if (seenUsers.has(username)) errors.push('文件内用户重复')
  if (!VALID_PERMISSIONS.includes(permissionLower)) errors.push('权限须为 read/write/read_write')
  if (topics.length === 0) errors.push('至少一个 topic')
  if (topics.length > 20) errors.push('最多 20 个 topic')
  const topicSeen = new Set<string>()
  for (const t of topics) {
    if (!TOPIC_NAME_REGEX.test(t) || t === '.' || t === '..') errors.push(`topic 不合法: ${t}`)
    if (topicSeen.has(t)) errors.push(`topic 重复: ${t}`)
    topicSeen.add(t)
  }
  if (!VALID_PATTERNS.includes(pattern)) errors.push('匹配方式须为 literal/prefixed')
  if (hasRead(permissionLower)) {
    if (!groupPrefix) errors.push('读权限需消费组前缀')
    else if (groupPrefix !== '*' && !GROUP_NAME_REGEX.test(groupPrefix)) errors.push('消费组前缀不合法')
  }
  for (const extra of extras) {
    if (!VALID_EXTRAS.includes(extra)) errors.push(`不支持的增强选项: ${extra}`)
  }

  if (USERNAME_REGEX.test(username)) seenUsers.add(username)

  return {
    line,
    username,
    permission: (VALID_PERMISSIONS.includes(permissionLower) ? permissionLower : 'read_write') as PermissionBatchRow['permission'],
    topics,
    topic_pattern: (VALID_PATTERNS.includes(pattern) ? pattern : 'literal') as PermissionBatchRow['topic_pattern'],
    group_prefix: groupPrefix,
    extras,
    errors,
  }
}

export interface ParsePermissionBatchResult {
  rows: PermissionBatchRow[]
  // 整个文件级别错误（表头不符 / 超行数上限），rows 为空
  error?: string
}

// 解析并校验整个 CSV 文本
export function parsePermissionBatchCSV(text: string): ParsePermissionBatchResult {
  const lines = text.replace(/^\ufeff/, '').split(/\r?\n/).filter(l => l.trim() !== '')
  if (lines.length === 0) {
    return { rows: [], error: '文件为空' }
  }
  const header = parseCSVLine(lines[0]).map(h => h.toLowerCase())
  if (header.join(',') !== 'username,permission,topics,topic_pattern,group_prefix,extras') {
    return { rows: [], error: '表头不符合模板格式，请下载模板后按列填写' }
  }
  if (lines.length - 1 > MAX_PERMISSION_BATCH_ROWS) {
    return { rows: [], error: `单次最多导入 ${MAX_PERMISSION_BATCH_ROWS} 行` }
  }
  const seenUsers = new Set<string>()
  const rows: PermissionBatchRow[] = []
  for (let i = 1; i < lines.length; i++) {
    const fields = parseCSVLine(lines[i])
    if (fields.length !== 6) {
      rows.push({
        line: i + 1,
        username: fields[0] || '',
        permission: 'read_write',
        topics: [],
        topic_pattern: 'literal',
        group_prefix: '',
        extras: [],
        errors: [`列数错误（${fields.length} 列，应为 6 列）`],
      })
      continue
    }
    rows.push(validateRow(fields, i + 1, seenUsers))
  }
  return { rows }
}

// 读取 CSV 文件文本（复用编码探测：UTF-8 BOM → 严格 UTF-8 → GBK 兜底）
export { readCSVFileAsText }

// 下载 CSV 模板（UTF-8 BOM）
export function downloadPermissionTemplate() {
  const blob = new Blob([PERMISSION_CSV_TEMPLATE], { type: 'text/csv;charset=utf-8' })
  const url = URL.createObjectURL(blob)
  const a = document.createElement('a')
  a.href = url
  a.download = 'permission_batch_template.csv'
  a.click()
  URL.revokeObjectURL(url)
}
