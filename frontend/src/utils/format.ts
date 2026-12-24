import type { BatchDeleteVideosResponse, DeleteVideoResponse, SiteKey } from '../types/api'

export function videoDeletionNotice(result: DeleteVideoResponse | BatchDeleteVideosResponse, deleteLocal: boolean) {
  const batch = 'deleted_count' in result
  const deleted = batch ? result.deleted_count : 1
  const files = batch ? result.deleted_files_count : Number(result.deleted_local_file)
  const skipped = batch ? result.skipped_active_count || 0 : 0
  const errors = result.file_errors || []
  const parts = [`已从去重库删除 ${deleted} 条记录`]
  if (deleteLocal || files > 0 || errors.length) parts.push(`删除本地文件 ${files} 个`)
  if (skipped) parts.push(`跳过 ${skipped} 条处理中记录`)
  if (errors.length) parts.push(`本地清理有 ${errors.length} 项错误。${errors[0]}${errors.length > 1 ? '。详情见实时日志' : ''}`)
  return { message: parts.join('，'), type: errors.length ? 'warning' : 'info' } as const
}

type NumericValue = string | number | null | undefined
type DateValue = string | number | Date | null | undefined
type StatusMeta = { label: string; dot: string }

export function formatBytes(bytes: NumericValue): string {
  const n = Number(bytes || 0)
  if (n <= 0) return '0 B'
  const units = ['B', 'KB', 'MB', 'GB', 'TB']
  let idx = 0
  let val = n
  while (val >= 1024 && idx < units.length - 1) {
    val /= 1024
    idx += 1
  }
  return `${val >= 100 ? val.toFixed(0) : val.toFixed(1)} ${units[idx]}`
}

export function formatSpeed(bps: NumericValue): string {
  const n = Number(bps || 0)
  if (n <= 0) return ''
  return `${formatBytes(n)}/s`
}

export function formatLogTime(iso: DateValue): string {
  if (!iso) return '--:--:--'
  const d = new Date(iso)
  if (Number.isNaN(d.getTime())) return String(iso).slice(11, 19)
  const pad = (v: number) => String(v).padStart(2, '0')
  return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`
}

export function formatLogTimestamp(iso: DateValue): string {
  if (!iso) return ''
  const d = new Date(iso)
  if (Number.isNaN(d.getTime())) return String(iso).replace('T', ' ').slice(0, 19)
  const pad = (v: number) => String(v).padStart(2, '0')
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${formatLogTime(iso)}`
}

export function formatDateTime(iso: DateValue): string {
  if (!iso) return '—'
  const d = new Date(iso)
  if (Number.isNaN(d.getTime())) return String(iso).replace('T', ' ').slice(0, 19)
  const pad = (v: number) => String(v).padStart(2, '0')
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}`
}

export function formatPublishedDate(raw: string | null | undefined): string {
  const text = String(raw || '').trim()
  if (!text) return ''
  const match = text.match(/^(\d{4}-\d{2}-\d{2})/)
  return match ? match[1] : ''
}

export function formatVideoDuration(seconds: NumericValue): string {
  const total = Math.floor(Number(seconds || 0))
  if (!Number.isFinite(total) || total <= 0) return ''
  const hrs = Math.floor(total / 3600)
  const mins = Math.floor((total % 3600) / 60)
  const secs = total % 60
  const pad = (v: number) => String(v).padStart(2, '0')
  if (hrs > 0) return `${hrs}:${pad(mins)}:${pad(secs)}`
  return `${mins}:${pad(secs)}`
}

export function jobStatusMeta(status: string): StatusMeta & { variant: 'outline' | 'secondary' | 'destructive' } {
  const map: Partial<Record<string, StatusMeta & { variant: 'outline' | 'secondary' | 'destructive' }>> = {
    queued: { label: '排队中', dot: 'bg-amber-400', variant: 'outline' },
    scanning: { label: '扫描解析中', dot: 'bg-brand status-dot-glow-brand animate-pulse', variant: 'secondary' },
    running: { label: '执行中', dot: 'bg-brand status-dot-glow-brand animate-pulse', variant: 'secondary' },
    cancelling: { label: '停止中', dot: 'bg-amber-500 status-dot-glow-amber animate-pulse', variant: 'outline' },
    completed: { label: '已完成', dot: 'bg-emerald-500', variant: 'outline' },
    partial_failed: { label: '部分失败', dot: 'bg-amber-500', variant: 'outline' },
    cancelled: { label: '已取消', dot: 'bg-zinc-400', variant: 'outline' },
    failed: { label: '执行失败', dot: 'bg-red-500', variant: 'destructive' },
  }
  return map[status] || { label: status || '未知', dot: 'bg-zinc-400', variant: 'outline' }
}

export function itemStatusMeta(status: string): StatusMeta {
  const map: Partial<Record<string, StatusMeta>> = {
    pending: { label: '等待', dot: 'bg-zinc-400' },
    downloading: { label: '下载中', dot: 'bg-brand status-dot-glow-brand animate-pulse' },
    remuxing: { label: '封装中', dot: 'bg-violet-500 status-dot-glow-violet animate-pulse' },
    downloaded: { label: '已落盘', dot: 'bg-sky-500' },
    uploading: { label: '上传中', dot: 'bg-amber-500 status-dot-glow-amber animate-pulse' },
    done: { label: '已上传', dot: 'bg-emerald-500' },
    skipped: { label: '跳过', dot: 'bg-zinc-400' },
    failed: { label: '失败', dot: 'bg-red-500' },
    cancelled: { label: '取消', dot: 'bg-zinc-400' },
  }
  return map[status] || { label: status || '未知', dot: 'bg-zinc-400' }
}

export function videoStatusMeta(status: string): StatusMeta {
  const map: Partial<Record<string, StatusMeta>> = {
    uploaded: { label: '已上传云端', dot: 'bg-emerald-500' },
    downloaded: { label: '本地已下载', dot: 'bg-sky-500' },
    baseline: { label: '仅基线去重', dot: 'bg-zinc-400' },
  }
  return map[status] || { label: status || '未知', dot: 'bg-zinc-400' }
}

export function targetTypeMeta(targetType: string): string {
  const map: Partial<Record<string, string>> = {
    model: 'Model',
    creator: 'Creator',
    pornstar: 'Pornstar',
    channel: 'Channel',
    users: 'User',
    favorites: '收藏夹',
    liked: '我的点赞',
    auto: '自动',
  }
  return map[targetType] || targetType || '未知'
}

export function siteMeta(site: string | null | undefined): {
  key: SiteKey; code: 'PH' | 'XH'; label: string; pillClass: string
} {
  const norm = String(site || 'pornhub').trim().toLowerCase()
  if (norm === 'xhamster' || norm === 'xh') {
    return {
      key: 'xhamster',
      code: 'XH',
      label: 'xHamster',
      pillClass: 'border-red-500/30 bg-red-500/10 text-red-600 dark:text-red-400',
    }
  }
  return {
    key: 'pornhub',
    code: 'PH',
    label: 'PornHub',
    pillClass: 'border-[#ff9000]/35 bg-[#ff9000]/12 text-[#d97000] dark:bg-[#ff9000]/15 dark:text-[#ff9900]',
  }
}

const AVATAR_PALETTES = [
  'from-zinc-700 to-zinc-900 dark:from-zinc-700 dark:to-zinc-800',
  'from-neutral-700 to-zinc-900 dark:from-zinc-700 dark:to-neutral-800',
  'from-stone-700 to-zinc-900 dark:from-stone-700 dark:to-zinc-800',
  'from-slate-700 to-zinc-900 dark:from-slate-700 dark:to-zinc-800',
]

export function avatarGradient(seed: NumericValue): string {
  const s = String(seed || 'phdl')
  let hash = 0
  for (let i = 0; i < s.length; i += 1) {
    hash = (hash * 31 + s.charCodeAt(i)) >>> 0
  }
  return AVATAR_PALETTES[hash % AVATAR_PALETTES.length]
}
