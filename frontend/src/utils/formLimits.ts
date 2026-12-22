import type { SettingsInput } from '../types/api'

/** Page numbers and in-page video positions accepted by the backend list scanner. */
export const MAX_PAGE_SCOPE = 10000

export type PageRangeField = 'start' | 'end' | 'range'

export interface PageRangeIssue {
  field: PageRangeField | ''
  message: string
}

export type NumericSettingKey = {
  [K in keyof SettingsInput]-?: SettingsInput[K] extends number | '' ? K : never
}[keyof SettingsInput]

export interface NumericSettingLimit {
  field: NumericSettingKey
  label: string
  min: number
  max: number | null
  integer: boolean
}

export interface FormValidationIssue {
  field: string
  message: string
}

function readNumeric(value: unknown): { empty: boolean; value: number | null } {
  if (value === null || value === undefined) return { empty: true, value: null }
  if (typeof value === 'number') return { empty: false, value: Number.isFinite(value) ? value : null }
  const text = String(value).trim()
  if (!text) return { empty: true, value: null }
  const parsed = Number(text)
  return { empty: false, value: Number.isFinite(parsed) ? parsed : null }
}

export function validatePageNumber(value: unknown, label = '页码'): string {
  const parsed = readNumeric(value)
  if (parsed.empty) return `${label}不能为空。`
  if (parsed.value === null || !Number.isInteger(parsed.value) || parsed.value < 1 || parsed.value > MAX_PAGE_SCOPE) {
    return `${label}必须为 1 到 ${MAX_PAGE_SCOPE} 之间的整数。`
  }
  return ''
}

export function validatePageRange(
  startValue: unknown,
  endValue: unknown,
  startLabel = '起始页',
  endLabel = '结束页',
): PageRangeIssue {
  const start = readNumeric(startValue)
  const end = readNumeric(endValue)
  if (start.empty && end.empty) {
    return { field: 'range', message: `${startLabel}和${endLabel}不能为空。` }
  }
  if (start.empty) return { field: 'start', message: `${startLabel}不能为空。` }
  if (end.empty) return { field: 'end', message: `${endLabel}不能为空。` }
  if (start.value === null || !Number.isInteger(start.value) || start.value < 1 || start.value > MAX_PAGE_SCOPE) {
    return { field: 'start', message: `${startLabel}必须为 1 到 ${MAX_PAGE_SCOPE} 之间的整数。` }
  }
  if (end.value === null || !Number.isInteger(end.value) || end.value < 1 || end.value > MAX_PAGE_SCOPE) {
    return { field: 'end', message: `${endLabel}必须为 1 到 ${MAX_PAGE_SCOPE} 之间的整数。` }
  }
  if (end.value < start.value) {
    return { field: 'range', message: `${endLabel}不能小于${startLabel}。` }
  }
  return { field: '', message: '' }
}

/**
 * Limits mirrored from `backend/src/config.rs` `RuntimeSettings::from_json_value`.
 * Keep this list aligned with the backend validation before changing a bound.
 */
export const SETTINGS_NUMERIC_LIMITS: readonly NumericSettingLimit[] = Object.freeze([
  { field: 'yescaptcha_timeout_seconds', label: '验证码超时时间', min: 30, max: 600, integer: false },
  { field: 'request_timeout', label: '页面请求超时', min: 5, max: 180, integer: false },
  { field: 'max_retries_page_fetch', label: '页面请求最大重试次数', min: 0, max: 10, integer: true },
  { field: 'retry_delay_base', label: '重试延迟基数', min: 0, max: 30, integer: false },
  { field: 'retry_delay_max', label: '重试延迟上限', min: 0, max: 120, integer: false },
  { field: 'page_delay_min', label: '翻页最小间隔', min: 0, max: 10, integer: false },
  { field: 'page_delay_max', label: '翻页最大间隔', min: 0, max: 20, integer: false },
  { field: 'max_concurrent_downloads', label: '下载并发数', min: 1, max: 16, integer: true },
  { field: 'max_concurrent_video_details', label: '详情页并发解析数', min: 1, max: 40, integer: true },
  { field: 'max_concurrent_list_pages', label: '列表页预取并发数', min: 1, max: 20, integer: true },
  { field: 'download_attempts', label: '单文件下载重试次数', min: 1, max: 10, integer: true },
  { field: 'min_file_size_bytes', label: '最小有效视频体积', min: 1, max: null, integer: true },
  { field: 'upload_batch_size', label: '上传批量大小', min: 1, max: 100, integer: true },
  { field: 'upload_workers', label: '上传并发数', min: 1, max: 8, integer: true },
  { field: 'max_pending_upload_files', label: '待上传最大本地堆积数', min: 1, max: 200, integer: true },
  { field: 'min_free_disk_gb', label: 'VPS 最低保留磁盘空间', min: 0, max: 500, integer: false },
  { field: 'rclone_transfers', label: 'Rclone 传输并发数', min: 1, max: 16, integer: true },
  { field: 'rclone_checkers', label: 'Rclone 校验并发数', min: 1, max: 32, integer: true },
  { field: 'rclone_pikpak_upload_concurrency', label: 'PikPak 上传并发数', min: 1, max: 32, integer: true },
  { field: 'rclone_tpslimit', label: 'Rclone TPS 限制', min: 0, max: 100, integer: true },
  { field: 'rclone_tpslimit_burst', label: 'Rclone TPS 突发', min: 0, max: 100, integer: true },
  { field: 'rclone_timeout_seconds', label: 'Rclone 超时时间', min: 30, max: 86400, integer: true },
  { field: 'update_target_concurrency', label: '追更扫描目标并发', min: 1, max: 16, integer: true },
])

export function numericLimitMessage(limit: NumericSettingLimit): string {
  const unit = limit.integer ? '整数' : '数值'
  if (limit.max === null) {
    return `${limit.label}（${limit.field}）必须为不小于 ${limit.min} 的${unit}。`
  }
  return `${limit.label}（${limit.field}）必须为 ${limit.min} 到 ${limit.max} 之间的${unit}。`
}

export function validateSettingsForm(
  form: Partial<SettingsInput> | Record<string, unknown> | null | undefined,
): FormValidationIssue[] {
  if (!form) return []
  const record = form as Record<string, unknown>
  const issues: FormValidationIssue[] = []
  const scheduleTime = String(record.schedule_time ?? '').trim()
  const scheduleEnabled = Boolean(record.schedule_enabled)
  const scheduleMatch = /^(\d{2}):(\d{2})$/.exec(scheduleTime)
  const scheduleValid = Boolean(
    scheduleMatch && Number(scheduleMatch[1]) <= 23 && Number(scheduleMatch[2]) <= 59,
  )
  if (scheduleEnabled && !scheduleValid) {
    issues.push({ field: 'schedule_time', message: '开启定时追更时必须填写有效时间（HH:MM，如 04:00）' })
  } else if (!scheduleEnabled && scheduleTime && !scheduleValid) {
    issues.push({ field: 'schedule_time', message: '定时追更时间格式无效，应为 HH:MM（如 04:00）' })
  }

  const parsed = new Map<string, number>()
  for (const limit of SETTINGS_NUMERIC_LIMITS) {
    if (!(limit.field in record)) continue
    const raw = readNumeric(record[limit.field])
    if (raw.empty) {
      issues.push({ field: limit.field, message: `${limit.label}（${limit.field}）不能为空。` })
      continue
    }
    if (
      raw.value === null ||
      (limit.integer && !Number.isInteger(raw.value)) ||
      raw.value < limit.min ||
      (limit.max !== null && raw.value > limit.max)
    ) {
      issues.push({ field: limit.field, message: numericLimitMessage(limit) })
      continue
    }
    parsed.set(limit.field, raw.value)
  }

  const pageDelayMin = parsed.get('page_delay_min')
  const pageDelayMax = parsed.get('page_delay_max')
  if (pageDelayMin !== undefined && pageDelayMax !== undefined && pageDelayMin > pageDelayMax) {
    issues.push({ field: 'page_delay_min', message: '列表翻页最小间隔不能大于最大间隔' })
  }
  const retryBase = parsed.get('retry_delay_base')
  const retryMax = parsed.get('retry_delay_max')
  if (retryBase !== undefined && retryMax !== undefined && retryBase > retryMax) {
    issues.push({ field: 'retry_delay_base', message: '重试基础退避不能大于最大退避' })
  }
  return issues
}
