import { afterEach, test, vi } from 'vitest'
import assert from 'node:assert/strict'
import { createPinia } from 'pinia'

import { api } from '../src/api/client'
import { useAppStore } from '../src/stores/app'
import type { JobItemRecord, JobRecord, JobStatus, LogEntry, SettingsInput, VideoListResponse } from '../src/types/api'
import { parseVideoLinks, safeExternalVideoUrl } from '../src/utils/videoLinks'
import { settingsPatch } from '../src/utils/settingsPatch'
import { buildExportFilename } from '../src/utils/exportFilename'
import { formatBytes, formatPublishedDate, formatSpeed, formatVideoDuration, siteMeta, targetTypeMeta, videoDeletionNotice } from '../src/utils/format'
import { parseSpecificVideoDraft, serializeSpecificVideoSpecs } from '../src/utils/specificVideos'
import {
  buildItemStatusPills,
  buildItemStatusPillsFromCounts,
  computeJobLiveMetrics,
  filterJobItemsByStatus,
  resolveItemUploaderLabel,
  resolveJobVisual,
} from '../src/utils/jobMeta'
import { appendLiveLog, mergeLogsSnapshot } from '../src/utils/logBuffer'
import {
  isAvatarDecoded,
  markAvatarBroken,
  markAvatarDecoded,
  resetAvatarCacheForTests,
  resolveEffectiveAvatarSrc,
  resolveTargetAvatarUrls,
} from '../src/utils/avatarCache'
import {
  buildTargetProfileVideosUrl,
  extractTargetFromInput,
  isXhamsterUrlText,
  normalizeTargetUsername,
  parseTargetUsernames,
} from '../src/utils/targetInput'
import {
  JOB_LIMITS,
  TARGETS_PAGE_SIZES,
  readListPreference,
  saveListPreference,
} from '../src/utils/listPreferences'
import {
  buildHistoryQueryKey,
  cancelHistoryPrefetches,
  getInflightHistoryPrefetch,
  invalidateHistoryCaches,
  prefetchHistoryQuery,
  readHistoryMetaCache,
  readHistoryQueryCache,
} from '../src/utils/historyCache'
import { makeJob, makeJobItem } from './fixtures'

afterEach(() => {
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
})

type JobTargetFixtures = NonNullable<Parameters<typeof resolveJobVisual>[1]>
type ItemFixture = Pick<JobItemRecord, 'id' | 'status' | 'progress_phase'>

test('the typed API client preserves JSON bodies, query filters and request options', async () => {
  const videoPage: VideoListResponse = { items: [], total: 0, page: 2, page_size: 30, facets: null, stats: null }
  const job = makeJob(1, 'queued', {})
  const fetchMock = vi.fn<typeof fetch>()
    .mockResolvedValueOnce(Response.json(videoPage))
    .mockResolvedValueOnce(Response.json({ job }))
  vi.stubGlobal('fetch', fetchMock)

  const { signal } = new AbortController()
  const result: VideoListResponse = await api.listVideos({ site: 'xhamster', page: 2, include_meta: false }, { signal })
  assert.deepEqual(result, videoPage)
  assert.deepEqual(fetchMock.mock.calls[0], [
    '/api/videos?site=xhamster&page=2&include_meta=false',
    { credentials: 'include', headers: { 'Content-Type': 'application/json' }, signal },
  ])

  assert.deepEqual(await api.createJob({ source_mode: 'target', auto_upload: false }), { job })
  assert.deepEqual(fetchMock.mock.calls[1], [
    '/api/jobs',
    {
      credentials: 'include',
      headers: { 'Content-Type': 'application/json' },
      method: 'POST',
      body: '{"source_mode":"target","auto_upload":false}',
    },
  ])
})

test('parseVideoLinks deduplicates by viewkey and counts invalid rows', () => {
  const input = [
    '# comment line',
    'https://www.pornhub.com/view_video.php?viewkey=abc123',
    'https://www.pornhub.com/embed/abc123',
    'https://de.pornhub.com/shorties/xyz789',
    'https://evil.example/view_video.php?viewkey=bad1',
    'not-a-url',
  ].join('\n')

  const res = parseVideoLinks(input)
  assert.deepEqual(res.urls, [
    'https://www.pornhub.com/view_video.php?viewkey=abc123',
    'https://de.pornhub.com/shorties/xyz789',
  ])
  assert.equal(res.duplicates, 1)
  assert.equal(res.invalid, 2)
})

test('history and job links restrict protocols and sites and fall back to the canonical video page', () => {
  const fallback = 'https://www.pornhub.com/view_video.php?viewkey=abc123'
  for (const url of [
    'javascript:alert(1)', 'data:text/html,test', 'file:///tmp/test',
    'https://pornhub.com.example.test/view_video.php?viewkey=abc123',
    'https://xhamster.com/videos/video-1234',
    'https://account:secret@www.pornhub.com/view_video.php?viewkey=abc123',
  ]) assert.equal(safeExternalVideoUrl(url, 'pornhub', 'abc123'), fallback)
  assert.equal(safeExternalVideoUrl('http://www.pornhub.com/embed/abc123', 'pornhub', 'abc123'), 'http://www.pornhub.com/embed/abc123')
  assert.equal(safeExternalVideoUrl('', 'xhamster', 'xh_1234'), 'https://xhamster.com/videos/video-1234')
  assert.equal(safeExternalVideoUrl('javascript:alert(1)', 'xhamster', ''), undefined)
})

test('settings save diffs draft fields and tool saves omit unsaved edits in other sections', () => {
  const saved = {
    ph_username: 'account',
    ph_password: '********',
    rclone_bin: 'rclone',
    rclone_remote: 'disk',
    serverchan_enabled: false,
    selectors: { list_page_main_containers: 'ul', list_page_li_fallback: 'li' },
  } as SettingsInput
  const draft = {
    ...saved,
    ph_password: 'new-password',
    rclone_bin: 'ignore-executable-edit',
    serverchan_enabled: true,
    selectors: { ...saved.selectors, list_page_main_containers: 'div' },
  }
  assert.deepEqual(settingsPatch(draft, saved), {
    ph_password: 'new-password',
    serverchan_enabled: true,
    selectors: { list_page_main_containers: 'div' },
  })
  assert.deepEqual(settingsPatch(draft, saved, (key) => key.startsWith('ph_')), { ph_password: 'new-password' })
  assert.deepEqual(settingsPatch(draft, saved, (key) => key.startsWith('rclone_')), {})
})

test('parseSpecificVideoDraft and serializeSpecificVideoSpecs support single and multi-page specs', () => {
  let step1 = parseSpecificVideoDraft('1, 3-5', [], 1)
  assert.equal(step1.invalidFound, false)
  assert.deepEqual(step1.tags, ['1页:1,3-5'])

  let step2 = parseSpecificVideoDraft('2, 4', step1.tags, 3)
  assert.equal(step2.invalidFound, false)
  assert.deepEqual(step2.tags, ['1页:1,3-5', '3页:2,4'])

  let step3 = parseSpecificVideoDraft('2:6-8; 1-9', step2.tags, 1)
  assert.equal(step3.invalidFound, false)
  assert.equal(serializeSpecificVideoSpecs(step3.tags, 1), '1-1,3-5,9;2-6-8;3-2,4')

  const bad = parseSpecificVideoDraft('8-3', [], 1)
  assert.equal(bad.invalidFound, true)
  assert.deepEqual(bad.tags, [])
})

test('buildExportFilename sanitizes illegal characters and appends active filters', () => {
  const filename = buildExportFilename({
    id: 12,
    kind: 'manual_target',
    params: {
      usernames: ['alice', 'bob'],
      target_type: 'favorites',
      pages: '1-3',
      quality: '2160,1080',
      keywords: 'cat:dog*',
    },
  })
  assert.equal(filename, 'alice+bob_favorites_P1-3_Q2160,1080_KWcatdog.txt')
})

test('formatBytes and formatSpeed format human readable sizes', () => {
  assert.equal(formatBytes(0), '0 B')
  assert.equal(formatBytes(1536), '1.5 KB')
  assert.equal(formatSpeed(10 * 1024 * 1024), '10.0 MB/s')
})

test('resolveJobVisual extracts category, display title, avatars, and capsules', () => {
  const targets = [
    {
      id: 3,
      username: 'kkfox-baby',
      display_name: 'KKFox baby',
      target_type: 'model',
      avatar_url: 'https://cdn.example/kkfox.jpg',
      enabled: true,
    },
  ] satisfies JobTargetFixtures

  const dlVisual = resolveJobVisual(
    {
      id: 18,
      kind: 'manual_target',
      label: '下载目标: kkfox-baby',
      params: { usernames: ['kkfox-baby'], target_type: 'model', pages: '1-2', quality: '1080', auto_upload: true },
    },
    targets
  )
  assert.equal(dlVisual.category.label, '目标下载')
  assert.equal(dlVisual.category.group, 'download')
  assert.equal(dlVisual.title, 'KKFox baby')
  assert.equal(dlVisual.avatars.length, 1)
  assert.equal(dlVisual.avatars[0].avatarUrl, 'https://cdn.example/kkfox.jpg')
  assert.ok(dlVisual.capsules.some((c) => c.text === '@kkfox-baby'))
  assert.ok(dlVisual.capsules.some((c) => c.text === '第 1-2 页'))
  assert.ok(dlVisual.capsules.some((c) => c.text === '1080p'))

  const updVisual = resolveJobVisual(
    {
      id: 15,
      kind: 'auto_update',
      label: '指定追更: KKFox baby',
      params: { target_ids: [3] },
    },
    targets
  )
  assert.equal(updVisual.category.label, '指定追更')
  assert.equal(updVisual.category.group, 'update')
  assert.equal(updVisual.title, 'KKFox baby')
  assert.ok(updVisual.capsules.some((c) => c.text === '@kkfox-baby' && c.handle === true))

  // Also shows @username uniformly even when display_name only differs by case
  const sameCaseVisual = resolveJobVisual(
    {
      id: 49,
      kind: 'manual_target',
      label: '下载目标: ariavix',
      params: { usernames: ['ariavix'], target_type: 'model', auto_upload: true },
    },
    [{ id: 9, username: 'ariavix', display_name: 'AriaVix', target_type: 'model', avatar_url: '', enabled: true }]
  )
  assert.equal(sameCaseVisual.title, 'AriaVix')
  assert.ok(sameCaseVisual.capsules.some((c) => c.text === '@ariavix' && c.handle === true))

  // Baseline sync single-target also shows @username uniformly
  const baseVisual = resolveJobVisual(
    {
      id: 48,
      kind: 'baseline_sync',
      label: '初始化基线: AriaVix (model)',
      params: { target_id: 9, pages: 'all' },
    },
    [{ id: 9, username: 'ariavix', display_name: 'AriaVix', target_type: 'model', avatar_url: '', enabled: true }]
  )
  assert.ok(baseVisual.capsules.some((c) => c.text === '@ariavix' && c.handle === true))
})

test('resolveJobVisual strips site prefixes from historical retry labels and keeps lineage', () => {
  for (const site of ['xHamster', 'PornHub']) {
    const visual = resolveJobVisual({
      kind: 'retry_items',
      label: `续传 · [${site}] 下载目标: alice (2 项)`,
      params: { source_job_id: 92, resume_count: 2 },
    })
    assert.equal(visual.title, 'alice')
    assert.equal(visual.avatars[0].username, 'alice')
    assert.ok(visual.capsules.some(({ text }) => text === '已续传 2 次'))
    assert.ok(visual.capsules.some(({ text }) => text === '源自 #92'))
  }
})

test('resolveJobVisual keeps the original category and profile on in-place resume', () => {
  const job = {
    kind: 'manual_target',
    label: '[xHamster] 下载目标: alice',
    params: {
      site: 'xhamster',
      usernames: ['alice'],
      profile_names: { alice: 'Alice' },
      profile_avatars: { alice: 'https://cdn.example/alice.jpg' },
      resume_count: 1,
    },
  } satisfies Partial<JobRecord>
  const visual = resolveJobVisual(job)
  assert.equal(visual.category.key, 'target_download')
  assert.equal(visual.title, 'Alice')
  assert.equal(visual.avatars[0].avatarUrl, 'https://cdn.example/alice.jpg')
  assert.deepEqual(visual.capsules.filter(({ text }) => /续传|源自/.test(text)), [{ text: '已续传 1 次' }])
  job.params.resume_count = 0
  assert.ok(resolveJobVisual(job).capsules.every(({ text }) => !text.startsWith('已续传')))
})

test('app store caps inactive job details and preserves active jobs and recent accesses', async () => {
  const store = useAppStore(createPinia())
  const job = (id: number, status: JobStatus = 'completed', resumeCount = 0) => ({
    ...makeJob(id, status, { resume_count: resumeCount }),
    params_json: JSON.stringify({ resume_count: resumeCount }),
  })
  vi.spyOn(api, 'getJob').mockImplementation(async (id) => ({
    job: job(id, id === 1 ? 'running' : id === 2 ? 'queued' : 'completed'),
    items: [makeJobItem(100 + id, id)],
  }))

  try {
    for (let id = 1; id <= 10; id++) await store.loadJobDetail(id)
    store.touchJobDetail(3)
    store.liveProgress[104] = {
      job_id: 4,
      item_id: 104,
      bytes_downloaded: 0,
      bytes_total: 0,
      speed_bps: 0,
      phase: 'downloading',
    }
    await store.loadJobDetail(11)
    assert.deepEqual(Object.keys(store.jobItems).map(Number), [1, 2, 3, 5, 6, 7, 8, 9, 10, 11])
    assert.equal(store.liveProgress[104], undefined)

    store._upsertJob(job(11, 'queued', 1))
    assert.deepEqual(store.jobs.slice(0, 3).map(({ id }) => id), [1, 11, 2])
    assert.equal(store._upsertJob(job(11)), false)
    assert.equal(store.jobs[1].status, 'queued')
    await store.loadJobDetail(12)
    assert.ok(Array.isArray(store.jobItems[11]))
    assert.equal(Object.keys(store.jobItems).length, 11)
  } finally {
    store._resetSessionState()
  }
})

test('computeJobLiveMetrics includes fractional byte progress and speed while done_items is 0', () => {
  const job = { id: 18, kind: 'manual_target', status: 'running', total_items: 9, done_items: 0 } satisfies Partial<JobRecord>
  const liveProgress = {
    101: { job_id: 18, item_id: 101, bytes_downloaded: 50 * 1024 * 1024, bytes_total: 100 * 1024 * 1024, speed_bps: 12 * 1024 * 1024 },
    102: { job_id: 18, item_id: 102, bytes_downloaded: 40 * 1024 * 1024, bytes_total: 100 * 1024 * 1024, speed_bps: 8 * 1024 * 1024 },
  }
  const metrics = computeJobLiveMetrics(job, liveProgress, null)
  assert.equal(metrics.percent, 10)
  assert.equal(metrics.speedBps, 20 * 1024 * 1024)
  assert.equal(metrics.downloadingCount, 2)
})

test('buildItemStatusPills groups items by fine-grained status in workflow order', () => {
  const items = [
    { id: 1, status: 'done' },
    { id: 2, status: 'uploading' },
    { id: 3, status: 'pending' },
    { id: 4, status: 'downloading' },
    { id: 5, status: 'downloaded' },
    { id: 6, status: 'failed' },
    { id: 7, status: 'skipped' },
    { id: 8, status: 'pending' },
    { id: 9, status: 'cancelled' },
    { id: 10, status: 'remuxing' },
  ] satisfies ItemFixture[]

  const pills = buildItemStatusPills(items)
  assert.deepEqual(
    pills.map((p) => [p.value, p.label, p.count]),
    [
      ['all', '全部', 10],
      ['downloading', '下载中', 1],
      ['remuxing', '封装中', 1],
      ['uploading', '上传中', 1],
      ['downloaded', '已落盘', 1],
      ['pending', '等待中', 2],
      ['done', '已上传', 1],
      ['skipped', '已跳过', 1],
      ['failed', '失败', 1],
      ['cancelled', '已取消', 1],
    ]
  )
  assert.equal(pills[0].dot, '')
  assert.equal(pills[1].dot, 'bg-brand')
  assert.equal(pills[2].dot, 'bg-violet-500')
  assert.equal(pills[3].dot, 'bg-amber-500')

  assert.deepEqual(
    filterJobItemsByStatus(items, 'remuxing').map((x) => x.id),
    [10]
  )
  assert.deepEqual(
    filterJobItemsByStatus(items, 'pending').map((x) => x.id),
    [3, 8]
  )
  assert.equal(filterJobItemsByStatus(items, 'all').length, 10)
})

test('computeJobLiveMetrics counts first-class remuxing status without double-subtracting downloading', () => {
  const job = { id: 55, kind: 'manual_target', status: 'running', total_items: 10, done_items: 2 } satisfies Partial<JobRecord>
  const metricsFromCounts = computeJobLiveMetrics(
    job,
    { 301: { job_id: 55, item_id: 301, bytes_downloaded: 100, bytes_total: 100, speed_bps: 0, phase: 'remuxing' } },
    { downloading: 2, remuxing: 1, uploading: 1, pending: 4, done: 2 },
  )
  assert.equal(metricsFromCounts.downloadingCount, 2)
  assert.equal(metricsFromCounts.remuxingCount, 1)
  assert.equal(metricsFromCounts.uploadingCount, 1)
  assert.match(metricsFromCounts.phaseText, /封装 MP4 \(1\)/)
})

test('buildItemStatusPills supports metadata labels and retains selected zero-count filter', () => {
  const items = [
    { id: 1, status: 'done' },
    { id: 2, status: 'pending' },
  ] satisfies ItemFixture[]
  const metaPills = buildItemStatusPills(items, { isMetadataJob: true, activeFilter: 'failed' })
  assert.deepEqual(
    metaPills.map((p) => [p.value, p.label, p.count]),
    [
      ['all', '全部', 2],
      ['pending', '等待补全', 1],
      ['done', '已补全', 1],
      ['failed', '失败', 0],
    ]
  )
})

test('resolveJobVisual target lookup cache reflects refreshed target arrays', () => {
  const job = {
    id: 21,
    kind: 'manual_target',
    label: '下载目标: alice',
    params: { usernames: ['alice'], target_type: 'model' },
  } satisfies Partial<JobRecord>
  const targetsV1 = [{ id: 1, username: 'alice', display_name: 'Alice V1', target_type: 'model', avatar_url: '' }] satisfies JobTargetFixtures
  const targetsV2 = [{ id: 1, username: 'alice', display_name: 'Alice V2', target_type: 'model', avatar_url: '' }] satisfies JobTargetFixtures

  assert.equal(resolveJobVisual(job, targetsV1).title, 'Alice V1')
  assert.equal(resolveJobVisual(job, targetsV1).title, 'Alice V1')
  assert.equal(resolveJobVisual(job, targetsV2).title, 'Alice V2')
})

test('upload phase distinguishes sending, verifying and queued work without counting finished entries', () => {
  const job = { ...makeJob(43, 'running', { auto_upload: true }), total_items: 3, done_items: 3 }
  const metrics = (phase: string) => computeJobLiveMetrics(job, {
    1: { job_id: job.id, item_id: 1, phase, bytes_total: 100, bytes_downloaded: 50 },
  })
  assert.equal(metrics('uploading').phaseText, '正在上传 1 个视频')
  assert.equal(metrics('verifying').phaseText, '正在校验 1 个已上传视频')
  assert.equal(metrics('queued').phaseText, '1 个视频等待上传')
  const mixed = computeJobLiveMetrics(job, {
    1: { job_id: job.id, item_id: 1, phase: 'uploading' },
    2: { job_id: job.id, item_id: 2, phase: 'verifying' },
    3: { job_id: job.id, item_id: 3, phase: 'queued' },
  }, { uploading: 3 })
  assert.equal(mixed.phaseText, '云端上传 (1) · 上传校验 (1) · 等待上传 (1)')
  assert.equal(mixed.uploadingCount, 3)
  const detail = computeJobLiveMetrics(job, { 1: { job_id: job.id, item_id: 1, phase: 'uploading', speed_bps: 100 } },
    [{ id: 1, status: 'done' }, { id: 2, status: 'uploading', progress_phase: 'verifying' }])
  assert.equal(detail.phaseText, '正在校验 1 个已上传视频')
  assert.equal(detail.uploadSpeedBps, 0)
})

test('computeJobLiveMetrics separates download and upload speeds by progress phase', () => {
  const job = { id: 42, kind: 'manual_target', status: 'running', total_items: 10, done_items: 2 } satisfies Partial<JobRecord>
  const liveProgress = {
    201: { job_id: 42, item_id: 201, bytes_downloaded: 50, bytes_total: 100, speed_bps: 60 * 1024 * 1024, phase: 'downloading' },
    202: { job_id: 42, item_id: 202, bytes_downloaded: 70, bytes_total: 100, speed_bps: 95 * 1024 * 1024, phase: 'uploading' },
    203: { job_id: 42, item_id: 203, bytes_downloaded: 100, bytes_total: 100, speed_bps: 0, phase: 'verifying' },
  }
  const metrics = computeJobLiveMetrics(job, liveProgress, null)
  assert.equal(metrics.downloadingCount, 1)
  assert.equal(metrics.uploadingCount, 2)
  assert.equal(metrics.downloadSpeedBps, 60 * 1024 * 1024)
  assert.equal(metrics.uploadSpeedBps, 95 * 1024 * 1024)
  assert.equal(metrics.speedBps, 60 * 1024 * 1024)
  assert.equal(metrics.percent, 25)
})

test('logBuffer discards stale pre-restart logs when backend boot_id resets log ids', () => {
  const preRestart = [
    { id: 1, boot_id: 'boot-old', ts: '2026-11-25T07:40:00+00:00', message: 'old 1' },
    { id: 2, boot_id: 'boot-old', ts: '2026-11-25T07:40:01+00:00', message: 'old 2' },
    { id: 3, boot_id: 'boot-old', ts: '2026-11-25T07:40:02+00:00', message: 'old 3' },
  ]
  const afterRestartSnapshot = [
    { id: 1, boot_id: 'boot-new', ts: '2026-11-25T08:02:00+00:00', message: 'PH-DL 后端已启动' },
  ]
  const merged = mergeLogsSnapshot(preRestart, afterRestartSnapshot)
  assert.deepEqual(
    merged.map((x) => `${x.boot_id}:${x.id}`),
    ['boot-new:1']
  )

  // Live WS log with id=2 from new boot must NOT be dropped as duplicate
  const afterLive = appendLiveLog(merged, {
    id: 2,
    boot_id: 'boot-new',
    ts: '2026-11-25T08:05:00+00:00',
    message: '开始检查 34 个追更目标的更新...',
  })
  assert.equal(afterLive.length, 2)
  assert.equal(afterLive[1].message, '开始检查 34 个追更目标的更新...')

  // Even if live WS log arrives directly before snapshot with a new boot_id, reset cleanly
  const directReset = appendLiveLog(preRestart, {
    id: 2,
    boot_id: 'boot-new',
    ts: '2026-11-25T08:05:00+00:00',
    message: 'fresh log',
  })
  assert.deepEqual(
    directReset.map((x) => `${x.boot_id}:${x.id}`),
    ['boot-new:2']
  )

  // Legacy cached logs without boot_id are cleanly replaced by new boot_id snapshot
  const legacyCached: Pick<LogEntry, 'id' | 'ts' | 'message' | 'boot_id'>[] = [
    { id: 1, ts: '2026-11-25T07:40:00+00:00', message: 'legacy 1' },
    { id: 50, ts: '2026-11-25T07:40:47+00:00', message: 'legacy 50' },
  ]
  const upgraded = mergeLogsSnapshot(legacyCached, afterRestartSnapshot)
  assert.deepEqual(
    upgraded.map((x) => `${x.boot_id}:${x.id}`),
    ['boot-new:1']
  )
})

test('computeJobLiveMetrics renders determinate scan bar for target updates and page text for single-target scans', () => {
  const updateJob = { id: 77, kind: 'check_updates', status: 'scanning', total_items: 0, done_items: 0 } satisfies Partial<JobRecord>
  const targetScan = computeJobLiveMetrics(updateJob, {}, [], {
    77: { mode: 'targets', scanned: 17, total: 34, current_target: 'Kuporovaa Krupa', found_new: 2 },
  })
  assert.equal(targetScan.indeterminate, false)
  assert.equal(targetScan.hasScanProgress, true)
  assert.equal(targetScan.percent, 50)
  assert.match(targetScan.phaseText, /17\/34/)
  assert.match(targetScan.phaseText, /Kuporovaa Krupa/)
  assert.match(targetScan.phaseText, /已发现 2 新/)

  const manualJob = { id: 78, kind: 'manual_target', status: 'scanning', total_items: 0, done_items: 0 } satisfies Partial<JobRecord>
  const pageScan = computeJobLiveMetrics(manualJob, {}, [], {
    78: { mode: 'pages', target_index: 1, total_targets: 1, current_target: 'alice', page: 3, found_videos: 42 },
  })
  assert.equal(pageScan.indeterminate, true)
  assert.equal(pageScan.hasScanProgress, false)
  assert.match(pageScan.phaseText, /alice/)
  assert.match(pageScan.phaseText, /第 3 页/)
  assert.match(pageScan.phaseText, /42/)
})

test('parseTargetUsernames splits commas/newlines, strips profile URLs, ignores non-profile URLs, and deduplicates', () => {
  const input = [
    'alice, bob，ALICE',
    'https://www.pornhub.com/model/candy-love/videos @charlie; https://www.pornhub.com/pornstar/dana',
    'https://www.pornhub.com/channels/unsupported-chan',
    'https://www.pornhub.com/view_video.php?viewkey=ph12345',
    'bad/path',
    'has?query',
  ].join('\n')
  assert.deepEqual(parseTargetUsernames(input), ['alice', 'bob', 'candy-love', 'charlie', 'dana'])
})

test('buildTargetProfileVideosUrl builds /videos profile links for all target types', () => {
  assert.equal(
    buildTargetProfileVideosUrl({ username: 'amatemure', target_type: 'model' }),
    'https://www.pornhub.com/model/amatemure/videos'
  )
  assert.equal(
    buildTargetProfileVideosUrl({ username: 'aria', target_type: 'pornstar' }),
    'https://www.pornhub.com/pornstar/aria/videos'
  )
  assert.equal(
    buildTargetProfileVideosUrl({ username: 'bob', target_type: 'users' }),
    ''
  )
  assert.equal(
    buildTargetProfileVideosUrl({ username: 'Hxiay', target_type: 'favorites' }),
    'https://www.pornhub.com/users/hxiay/videos/favorites'
  )
  assert.equal(
    buildTargetProfileVideosUrl({ username: '_currentUser_', target_type: 'liked' }),
    'https://www.pornhub.com/likedvideos'
  )
})

test('formatPublishedDate, formatVideoDuration, and enrich_metadata phase text', () => {
  assert.equal(formatPublishedDate('2026-10-05T10:35:49+00:00'), '2026-10-05')
  assert.equal(formatPublishedDate('2026-10-05'), '2026-10-05')
  assert.equal(formatPublishedDate(''), '')

  assert.equal(formatVideoDuration(759), '12:39')
  assert.equal(formatVideoDuration(3920), '1:05:20')
  assert.equal(formatVideoDuration(0), '')

  const runningMeta = computeJobLiveMetrics(
    { id: 89, kind: 'enrich_metadata', status: 'running', total_items: 100, done_items: 12 },
    {},
    null
  )
  assert.equal(runningMeta.phaseText, '正在补全基线元数据 (12/100)...')
})

test('listPreferences supports 10-item job limit and target page sizes including 0 (all)', () => {
  assert.ok(JOB_LIMITS.includes(10))
  assert.ok(TARGETS_PAGE_SIZES.includes(0))
  const backing = new Map<string, string>()
  vi.stubGlobal('localStorage', {
    getItem: (key: string) => backing.get(key) ?? null,
    setItem: (key: string, value: string) => backing.set(key, String(value)),
  })
  // Missing key must return fallback (24), not 0 via Number(null)
  assert.equal(readListPreference('targets', TARGETS_PAGE_SIZES, 24), 24)
  saveListPreference('targets', 0)
  assert.equal(readListPreference('targets', TARGETS_PAGE_SIZES, 24), 0)
  saveListPreference('jobs', 10)
  assert.equal(readListPreference('jobs', JOB_LIMITS, 30), 10)
})

test('parseVideoLinks supports xHamster modern/legacy URLs and mixed PornHub deduplication', () => {
  const input = [
    'https://www.pornhub.com/view_video.php?viewkey=ph66aa11',
    'https://xhamster.com/videos/some-video-title-xhOwQIZ',
    'https://zh.xhamster.com/videos/other-slug-xhOwQIZ?foo=1',
    'https://xhamster42.desi/movies/old-movie-12345678',
    'https://xhamster.com/embed/12345678',
    'https://xhamster.com/embed/xhAbCd99',
    'https://xhamster.com/creators/webtolove',
  ].join('\n')

  const res = parseVideoLinks(input)
  assert.deepEqual(res.urls, [
    'https://www.pornhub.com/view_video.php?viewkey=ph66aa11',
    'https://xhamster.com/videos/some-video-title-xhOwQIZ',
    'https://xhamster42.desi/movies/old-movie-12345678',
    'https://xhamster.com/embed/xhAbCd99',
  ])
  assert.equal(res.duplicates, 2)
  assert.equal(res.invalid, 1)
})

test('xHamster targetInput helpers detect site, extract targets, normalize usernames, and build profile URLs', () => {
  assert.equal(isXhamsterUrlText('https://xhamster.com/creators/luna-star'), true)
  assert.equal(isXhamsterUrlText('https://zh.xhamster42.desi/users/webtolove/videos'), true)
  assert.equal(isXhamsterUrlText('https://www.pornhub.com/model/alice'), false)

  assert.deepEqual(extractTargetFromInput('https://xhamster.com/creators/luna-star/newest'), {
    site: 'xhamster',
    target_type: 'creator',
    username: 'luna-star',
  })
  assert.deepEqual(extractTargetFromInput('https://xhamster.com/creators/miuzxc/shorts'), {
    site: 'xhamster',
    target_type: 'creator',
    username: 'miuzxc',
    shorts_only: true,
  })
  assert.deepEqual(extractTargetFromInput('https://xhamster.com/users/miuzxc_official/shorts'), {
    site: 'xhamster',
    target_type: 'users',
    username: 'miuzxc_official',
    shorts_only: true,
  })
  assert.deepEqual(parseVideoLinks('https://xhamster.com/shorts/wet-fucked-parking-lot-xhWCM4Ob').urls, [
    'https://xhamster.com/shorts/wet-fucked-parking-lot-xhWCM4Ob',
  ])
  assert.deepEqual(extractTargetFromInput('https://xhamster.com/pornstars/eva-elfie'), {
    site: 'xhamster',
    target_type: 'pornstar',
    username: 'eva-elfie',
  })
  assert.deepEqual(extractTargetFromInput('https://xhamster.com/channels/brazzers-network/newest'), {
    site: 'xhamster',
    target_type: 'channel',
    username: 'brazzers-network',
  })
  assert.deepEqual(extractTargetFromInput('https://xhamster.com/users/webtolove/videos'), {
    site: 'xhamster',
    target_type: 'users',
    username: 'webtolove',
  })
  assert.deepEqual(extractTargetFromInput('https://xhamster.com/my/favorites/videos'), {
    site: 'xhamster',
    target_type: 'favorites',
    username: '',
  })

  assert.equal(normalizeTargetUsername('https://xhamster.com/creators/luna-star/newest'), 'luna-star')
  assert.equal(normalizeTargetUsername('https://xhamster.com/channels/brazzers-network'), 'brazzers-network')
  assert.equal(normalizeTargetUsername('https://xhamster.com/users/webtolove/videos'), 'webtolove')

  assert.equal(
    buildTargetProfileVideosUrl({ site: 'xhamster', username: 'luna-star', target_type: 'creator' }),
    'https://xhamster.com/creators/luna-star/newest'
  )
  assert.equal(
    buildTargetProfileVideosUrl({ site: 'xhamster', username: 'eva-elfie', target_type: 'pornstar' }),
    'https://xhamster.com/pornstars/eva-elfie/newest'
  )
  assert.equal(
    buildTargetProfileVideosUrl({ site: 'xhamster', username: 'brazzers-network', target_type: 'channel' }),
    'https://xhamster.com/channels/brazzers-network/newest'
  )
  assert.equal(
    buildTargetProfileVideosUrl({ site: 'xhamster', username: 'webtolove', target_type: 'users' }),
    'https://xhamster.com/users/webtolove/videos'
  )
  assert.equal(
    buildTargetProfileVideosUrl({ site: 'xhamster', username: '_currentUser_', target_type: 'favorites' }),
    'https://xhamster.com/my/favorites/videos'
  )
})

test('siteMeta and targetTypeMeta format xHamster and PornHub labels', () => {
  assert.equal(siteMeta('xhamster').code, 'XH')
  assert.equal(siteMeta('xhamster').label, 'xHamster')
  assert.equal(siteMeta('pornhub').code, 'PH')
  assert.equal(siteMeta('').label, 'PornHub')
  assert.equal(targetTypeMeta('creator'), 'Creator')
  assert.equal(targetTypeMeta('channel'), 'Channel')
})

test('resolveJobVisual distinguishes xHamster favorites, site-scoped same usernames, and manual URL sites', () => {
  const targets = [
    { id: 1, site: 'pornhub', username: 'alice', display_name: 'PH Alice', target_type: 'model', avatar_url: '' },
    { id: 2, site: 'xhamster', username: 'alice', display_name: 'XH Alice', target_type: 'creator', avatar_url: '' },
    { id: 3, site: 'xhamster', username: '_currentUser_', display_name: 'xHamster Favorites', target_type: 'favorites', avatar_url: '' },
  ] satisfies JobTargetFixtures

  const xhFav = resolveJobVisual(
    { id: 90, kind: 'manual_target', params: { site: 'xhamster', target_type: 'favorites', usernames: [] } },
    targets
  )
  assert.equal(xhFav.site, 'xhamster')
  assert.equal(xhFav.title, '我的收藏视频')
  assert.equal(xhFav.avatars[0].isFavorites, true)
  assert.equal(xhFav.avatars[0].isLiked, false)

  const xhSameName = resolveJobVisual(
    { id: 91, kind: 'manual_target', params: { site: 'xhamster', target_type: 'creator', usernames: ['alice'] } },
    targets
  )
  assert.equal(xhSameName.site, 'xhamster')
  assert.equal(xhSameName.title, 'XH Alice')

  const xhUrls = resolveJobVisual(
    { id: 92, kind: 'manual_urls', params: { urls: ['https://xhamster.com/videos/demo-xhOwQIZ'] } },
    targets
  )
  assert.equal(xhUrls.site, 'xhamster')

  const mixedUrls = resolveJobVisual(
    {
      id: 93,
      kind: 'manual_urls',
      params: {
        urls: [
          'https://www.pornhub.com/view_video.php?viewkey=abc123',
          'https://xhamster.com/videos/demo-xhOwQIZ',
        ],
      },
    },
    targets
  )
  assert.equal(mixedUrls.site, '')

  assert.equal(
    buildExportFilename({
      id: 94,
      kind: 'manual_target',
      params: { site: 'xhamster', target_type: 'favorites', usernames: [] },
    }),
    'xHamster_Favorites.txt'
  )
})

test('computeJobLiveMetrics handles HLS remuxing phase without stalling overall job bar at 98%', () => {
  // Single-video job entering remuxing switches to indeterminate pulsing bar with explicit phase text
  const singleJob = { id: 100, kind: 'manual_target', status: 'running', total_items: 1, done_items: 0 } satisfies Partial<JobRecord>
  const singleItems = [{ id: 501, status: 'downloading', progress_phase: 'remuxing' }] satisfies ItemFixture[]
  const singleLive = {
    501: { job_id: 100, item_id: 501, bytes_downloaded: 500_000_000, bytes_total: 500_000_000, speed_bps: 0, phase: 'remuxing' },
  }
  const singleMetrics = computeJobLiveMetrics(singleJob, singleLive, singleItems)
  assert.equal(singleMetrics.downloadingCount, 0)
  assert.equal(singleMetrics.remuxingCount, 1)
  assert.equal(singleMetrics.indeterminate, true)
  assert.equal(singleMetrics.phaseText, '正在封装 MP4 (1 个视频)...')

  // Multi-video job with downloading + remuxing + uploading shows composite phase and determinate progress
  const multiJob = { id: 101, kind: 'manual_target', status: 'running', total_items: 4, done_items: 1 } satisfies Partial<JobRecord>
  const multiItems = [
    { id: 601, status: 'uploading' },
    { id: 602, status: 'downloading' },
    { id: 603, status: 'downloading' },
    { id: 604, status: 'pending' },
  ] satisfies ItemFixture[]
  const multiLive = {
    601: { job_id: 101, item_id: 601, bytes_downloaded: 50, bytes_total: 100, speed_bps: 80_000_000, phase: 'uploading' },
    602: { job_id: 101, item_id: 602, bytes_downloaded: 100, bytes_total: 100, speed_bps: 0, phase: 'remuxing' },
    603: { job_id: 101, item_id: 603, bytes_downloaded: 50, bytes_total: 100, speed_bps: 20_000_000, phase: 'downloading' },
  }
  const multiMetrics = computeJobLiveMetrics(multiJob, multiLive, multiItems)
  assert.equal(multiMetrics.downloadingCount, 1)
  assert.equal(multiMetrics.remuxingCount, 1)
  assert.equal(multiMetrics.uploadingCount, 1)
  assert.equal(multiMetrics.indeterminate, false)
  assert.equal(multiMetrics.phaseText, '正在并发下载 (1) · 封装 MP4 (1) · 云端上传 (1)')
  assert.equal(multiMetrics.downloadSpeedBps, 20_000_000)
  assert.equal(multiMetrics.uploadSpeedBps, 80_000_000)

  // Last remaining item of a multi-video job enters remuxing -> switches to indeterminate remuxing bar
  const lastRemuxJob = { id: 102, kind: 'manual_target', status: 'running', total_items: 5, done_items: 4 } satisfies Partial<JobRecord>
  const lastRemuxLive = {
    701: { job_id: 102, item_id: 701, bytes_downloaded: 300_000_000, bytes_total: 300_000_000, speed_bps: 0, phase: 'remuxing' },
  }
  const lastMetrics = computeJobLiveMetrics(lastRemuxJob, lastRemuxLive, null)
  assert.equal(lastMetrics.indeterminate, true)
  assert.equal(lastMetrics.remuxingCount, 1)
  assert.equal(lastMetrics.phaseText, '正在封装 MP4 (1 个视频)...')
})

test('resolveJobVisual and resolveItemUploaderLabel resolve profile names and avatars case-insensitively', () => {
  const job = {
    id: 96,
    kind: 'manual_target',
    label: '[xHamster] 下载目标: yourselena',
    params: {
      site: 'xhamster',
      usernames: ['yourselena'],
      target_type: 'auto',
      profile_names: { YourSelena: 'Your Selena' },
      profile_avatars: { YourSelena: 'https://ic-tt-nss.xhcdn.com/a/yourselena/avatar.jpg' },
    },
  } satisfies Partial<JobRecord>
  const visual = resolveJobVisual(job, [])
  assert.equal(visual.title, 'Your Selena')
  assert.equal(visual.avatars.length, 1)
  assert.equal(visual.avatars[0].avatarUrl, 'https://ic-tt-nss.xhcdn.com/a/yourselena/avatar.jpg')

  assert.deepEqual(
    resolveItemUploaderLabel({ site: 'xhamster', uploader: 'yourselena' }, [], job.params.profile_names),
    { label: 'Your Selena', isHandle: false }
  )
  assert.deepEqual(
    resolveItemUploaderLabel({ site: 'xhamster', uploader: 'unknown_user' }, [], job.params.profile_names),
    { label: 'unknown_user', isHandle: true }
  )
})

test('paginated job helpers build pills from status_counts, compute O(1) live metrics, and serialize api.getJob queries', async () => {
  const pills = buildItemStatusPillsFromCounts(
    { done: 66, downloading: 7, uploading: 5, pending: 2898 },
    2976,
    { activeFilter: 'failed' },
  )
  assert.deepEqual(
    pills.map((p) => [p.value, p.count]),
    [['all', 2976], ['downloading', 7], ['uploading', 5], ['pending', 2898], ['done', 66], ['failed', 0]],
  )

  const multiJob = { id: 101, kind: 'manual_target', status: 'running', total_items: 2976, done_items: 66 } satisfies Partial<JobRecord>
  const multiLive = {
    601: { job_id: 101, item_id: 601, bytes_downloaded: 50, bytes_total: 100, speed_bps: 80_000_000, phase: 'uploading' },
    602: { job_id: 101, item_id: 602, bytes_downloaded: 100, bytes_total: 100, speed_bps: 0, phase: 'remuxing' },
    603: { job_id: 101, item_id: 603, bytes_downloaded: 50, bytes_total: 100, speed_bps: 20_000_000, phase: 'downloading' },
  }
  const metrics = computeJobLiveMetrics(
    multiJob,
    multiLive,
    { done: 66, uploading: 1, downloading: 2, pending: 2907 },
  )
  assert.equal(metrics.total, 2976)
  assert.equal(metrics.downloadingCount, 1)
  assert.equal(metrics.remuxingCount, 1)
  assert.equal(metrics.uploadingCount, 1)
  assert.equal(metrics.downloadSpeedBps, 20_000_000)
  assert.equal(metrics.uploadSpeedBps, 80_000_000)

  const fetchMock = vi.fn<typeof fetch>()
    .mockResolvedValueOnce(Response.json({ job: makeJob(5, 'completed', {}), items: [] }))
    .mockResolvedValueOnce(Response.json({ job: makeJob(5, 'completed', {}), items: [], paginated: true }))
  vi.stubGlobal('fetch', fetchMock)

  await api.getJob(5)
  await api.getJob(5, { page: 2, page_size: 50, status: 'failed' })
  assert.equal(fetchMock.mock.calls[0][0], '/api/jobs/5')
  assert.equal(fetchMock.mock.calls[1][0], '/api/jobs/5?page=2&page_size=50&status=failed')
})

test('historyCache normalizes uploader casing, keeps matching inflight hover prefetch, and populates site meta', async () => {
  invalidateHistoryCaches()
  const baseQuery = {
    site: 'pornhub' as const,
    search: '',
    uploader: 'Alice',
    status: '' as const,
    quality: '',
    time_range: '' as const,
    sort_by: 'activity' as const,
    page: 1,
    page_size: 30,
  }
  const keyLower = buildHistoryQueryKey({ ...baseQuery, uploader: ' alice ' })
  const keyMixed = buildHistoryQueryKey(baseQuery)
  assert.equal(keyLower, keyMixed)

  let resolveHoverA!: (val: VideoListResponse) => void
  let signalA: AbortSignal | undefined
  let resolveHoverB!: (val: VideoListResponse) => void
  let signalB: AbortSignal | undefined
  const fetcher = vi.fn((query: { uploader: string }, opts?: { signal?: AbortSignal }) => {
    return new Promise<VideoListResponse>((resolve) => {
      if (query.uploader === 'Alice') {
        signalA = opts?.signal
        resolveHoverA = resolve
      } else {
        signalB = opts?.signal
        resolveHoverB = resolve
      }
    })
  })

  // Starting a second hover prefetch aborts the first hover prefetch (single-slot).
  prefetchHistoryQuery({ ...baseQuery, uploader: 'Alice', include_meta: false }, 'hover', fetcher)
  assert.ok(getInflightHistoryPrefetch(keyMixed))
  assert.equal(signalA?.aborted, false)

  const keyBob = buildHistoryQueryKey({ ...baseQuery, uploader: 'Bob' })
  prefetchHistoryQuery({ ...baseQuery, uploader: 'Bob', include_meta: true }, 'hover', fetcher)
  assert.equal(signalA?.aborted, true)
  assert.equal(signalB?.aborted, false)
  assert.equal(getInflightHistoryPrefetch(keyBob)?.includesMeta, true)

  // Cancelling other prefetches with keepKey preserves the matching clicked uploader request.
  cancelHistoryPrefetches({ keepKey: keyBob })
  assert.equal(signalB?.aborted, false)
  const pendingBob = getInflightHistoryPrefetch(keyBob)
  assert.ok(pendingBob)

  resolveHoverB({
    items: [
      {
        viewkey: 'vk_bob_1',
        title: 'Bob Video',
        uploader: 'Bob',
        uploader_display_name: 'Bob Official',
        target_type: 'model',
        site: 'pornhub',
        quality: '1080p',
        video_page_url: 'https://www.pornhub.com/view_video.php?viewkey=vk_bob_1',
        status: 'uploaded',
        local_path: '',
        remote_path: '',
        file_size: 1024,
        published_at: '2026-12-01',
        duration_seconds: 120,
        downloaded_at: null,
        uploaded_at: '2026-12-02T00:00:00Z',
        created_at: '2026-12-02T00:00:00Z',
        upload_requested: 1,
      },
    ],
    total: 1,
    page: 1,
    page_size: 30,
    stats: { total: 50, uploaded: 40, downloaded: 5, baseline: 5, published_7d: 3, baseline_missing_metadata: 2 },
    facets: { sites: ['pornhub'], uploaders: ['Bob'], uploader_labels: { Bob: 'Bob Official' }, qualities: ['1080p'] },
  })
  const settled = await pendingBob.promise
  assert.equal(settled?.total, 1)
  assert.equal(readHistoryQueryCache(keyBob)?.items[0].viewkey, 'vk_bob_1')
  assert.equal(readHistoryMetaCache('pornhub')?.stats.total, 50)
  assert.equal(readHistoryMetaCache('pornhub')?.facets.uploader_labels?.Bob, 'Bob Official')

  // Reject stale Alice resolution after abort without writing to cache.
  resolveHoverA({ items: [], total: 0, page: 1, page_size: 30, facets: null, stats: null })
  await Promise.resolve()
  assert.equal(readHistoryQueryCache(keyMixed), null)

  invalidateHistoryCaches()
  assert.equal(readHistoryQueryCache(keyBob), null)
  assert.equal(readHistoryMetaCache('pornhub'), null)
})

test('video imports deduplicate only within the same site', () => {
  const ph = 'https://www.pornhub.com/view_video.php?viewkey=xhSame01'
  const xh = 'https://xhamster.com/videos/xhSame01'
  assert.deepEqual(parseVideoLinks([ph, xh, ph, xh].join('\n')), { urls: [ph, xh], duplicates: 2, invalid: 0 })
})

test('avatarCache prefers same-origin cache url, falls back on error, and tracks decoded state', () => {
  resetAvatarCacheForTests()
  try {
    const urls = resolveTargetAvatarUrls({
      avatar_url: 'https://ei.phncdn.com/pics/users/1/avatar.jpg',
      avatar_cache_url: '/api/targets/1/avatar/0123456789ab',
    })
    assert.deepEqual(urls, {
      primary: '/api/targets/1/avatar/0123456789ab',
      fallback: 'https://ei.phncdn.com/pics/users/1/avatar.jpg',
    })
    assert.equal(resolveEffectiveAvatarSrc(urls.primary, urls.fallback), urls.primary)
    assert.equal(isAvatarDecoded(urls.primary), false)

    markAvatarDecoded(urls.primary)
    assert.equal(isAvatarDecoded(urls.primary), true)

    markAvatarBroken(urls.primary)
    assert.equal(isAvatarDecoded(urls.primary), false)
    assert.equal(resolveEffectiveAvatarSrc(urls.primary, urls.fallback), urls.fallback)

    markAvatarBroken(urls.fallback)
    assert.equal(resolveEffectiveAvatarSrc(urls.primary, urls.fallback), '')

    const visual = resolveJobVisual(
      { id: 1, kind: 'manual_target', params: { usernames: ['alice'], target_type: 'model' } },
      [{
        id: 1,
        username: 'alice',
        display_name: 'Alice',
        target_type: 'model',
        avatar_url: 'https://ei.phncdn.com/pics/users/1/avatar.jpg',
        avatar_cache_url: '/api/targets/1/avatar/0123456789ab',
      }],
    )
    assert.equal(visual.avatars[0].avatarUrl, '/api/targets/1/avatar/0123456789ab')
    assert.equal(visual.avatars[0].fallbackAvatarUrl, 'https://ei.phncdn.com/pics/users/1/avatar.jpg')
  } finally {
    resetAvatarCacheForTests()
  }
})

test('computeJobLiveMetrics applies 70/30 upload weighting, caps active percent at 99.9%, and avoids stale retry/progress inflation', () => {
  // 1) Concurrent download (2 at 90%) + cloud upload (7 at 50%) + 1 done = 82.1%, NOT 100%
  const uploadJob = {
    id: 182,
    kind: 'auto_update',
    status: 'running',
    params: {},
    total_items: 10,
    done_items: 8,
    uploaded_items: 1,
    failed_items: 0,
    skipped_items: 0,
  } satisfies Partial<JobRecord>
  const concurrentLive = {
    1: { job_id: 182, item_id: 1, bytes_downloaded: 90, bytes_total: 100, speed_bps: 15_000_000, phase: 'downloading' },
    2: { job_id: 182, item_id: 2, bytes_downloaded: 90, bytes_total: 100, speed_bps: 16_000_000, phase: 'downloading' },
    3: { job_id: 182, item_id: 3, bytes_downloaded: 50, bytes_total: 100, speed_bps: 20_000_000, phase: 'uploading' },
    4: { job_id: 182, item_id: 4, bytes_downloaded: 50, bytes_total: 100, speed_bps: 20_000_000, phase: 'uploading' },
    5: { job_id: 182, item_id: 5, bytes_downloaded: 50, bytes_total: 100, speed_bps: 20_000_000, phase: 'uploading' },
    6: { job_id: 182, item_id: 6, bytes_downloaded: 50, bytes_total: 100, speed_bps: 20_000_000, phase: 'uploading' },
    7: { job_id: 182, item_id: 7, bytes_downloaded: 50, bytes_total: 100, speed_bps: 10_000_000, phase: 'uploading' },
    8: { job_id: 182, item_id: 8, bytes_downloaded: 50, bytes_total: 100, speed_bps: 10_000_000, phase: 'uploading' },
    9: { job_id: 182, item_id: 9, bytes_downloaded: 50, bytes_total: 100, speed_bps: 12_000_000, phase: 'uploading' },
  }
  const m1 = computeJobLiveMetrics(uploadJob, concurrentLive, null, null, { uploadExpected: true })
  assert.equal(m1.percent, 82.1)
  assert.equal(m1.indeterminate, false)

  // 2) All 10 downloaded, 7 uploaded, 3 uploading at 50% -> 95.5% determinate (not stuck at 100% or hidden)
  const uploadingOnlyJob = {
    ...uploadJob,
    done_items: 10,
    uploaded_items: 7,
  } satisfies Partial<JobRecord>
  const uploadingOnlyLive = {
    3: { job_id: 182, item_id: 3, bytes_downloaded: 50, bytes_total: 100, speed_bps: 20_000_000, phase: 'uploading' },
    4: { job_id: 182, item_id: 4, bytes_downloaded: 50, bytes_total: 100, speed_bps: 20_000_000, phase: 'uploading' },
    5: { job_id: 182, item_id: 5, bytes_downloaded: 50, bytes_total: 100, speed_bps: 20_000_000, phase: 'uploading' },
  }
  const m2 = computeJobLiveMetrics(uploadingOnlyJob, uploadingOnlyLive, null, null, { uploadExpected: true })
  assert.equal(m2.percent, 95.5)
  assert.equal(m2.indeterminate, false)

  // 3) Near-complete active job (99.8%) NEVER rounds up to 100%
  const nearDone = computeJobLiveMetrics(
    { id: 183, kind: 'manual_target', status: 'running', params: { auto_upload: false }, total_items: 100, done_items: 99 },
    { 1: { job_id: 183, item_id: 1, bytes_downloaded: 80, bytes_total: 100, speed_bps: 1_000_000, phase: 'downloading' } },
    null,
    null,
    { uploadExpected: true },
  )
  assert.equal(nearDone.percent, 99.8)

  // 4) Pass-2 retry with stale failed_items=2 while 2 items are actively downloading must not hit 100%
  const pass2Stale = computeJobLiveMetrics(
    { id: 184, kind: 'manual_target', status: 'running', params: { auto_upload: false }, total_items: 10, done_items: 8, failed_items: 2 },
    {
      1: { job_id: 184, item_id: 1, bytes_downloaded: 20, bytes_total: 100, speed_bps: 1_000_000, phase: 'downloading' },
      2: { job_id: 184, item_id: 2, bytes_downloaded: 30, bytes_total: 100, speed_bps: 1_000_000, phase: 'downloading' },
    },
    null,
  )
  assert.equal(pass2Stale.percent, 85)

  // 5) Stale download liveProgress during 120ms flush window after done_items already reached total cannot double-count
  const staleLive = computeJobLiveMetrics(
    { id: 185, kind: 'manual_target', status: 'running', params: { auto_upload: true }, total_items: 10, done_items: 10, uploaded_items: 0 },
    { 1: { job_id: 185, item_id: 1, bytes_downloaded: 99, bytes_total: 100, speed_bps: 1_000_000, phase: 'downloading' } },
    null,
    null,
    { uploadExpected: true },
  )
  assert.equal(staleLive.percent, 70)
})

test('review: a pending retry must not complete the progress bar before its first byte', () => {
  const job = {
    id: 1, kind: 'manual_urls', status: 'running', params: { auto_upload: false },
    total_items: 1, done_items: 0, failed_items: 1, uploaded_items: 0,
  } satisfies Partial<JobRecord>
  // A per-item reset and the aggregate refresh are distinct events.
  const metrics = computeJobLiveMetrics(job, {}, { pending: 1 })
  assert.equal(metrics.percent, 0)
  assert.equal(metrics.failed, 0)
  const retry = computeJobLiveMetrics(job, {}, [{ id: 42, status: 'pending' }])
  assert.equal(retry.percent, 0)
  const final = computeJobLiveMetrics({ ...job, status: 'partial_failed' }, {}, { failed: 1 })
  assert.equal(final.failed, 1)
  assert.equal(final.percent, 100)
})

test('review: single and batch history removal warn when local cleanup fails', async () => {
  vi.stubGlobal('fetch', vi.fn()
    .mockResolvedValueOnce(Response.json({ deleted: true, deleted_local_file: false, file_errors: ['文件发生变化'] }))
    .mockResolvedValueOnce(Response.json({
      deleted_count: 3, deleted_files_count: 1, skipped_active_count: 1, deleted_viewkeys: ['a', 'b', 'c'],
      file_errors: ['文件占用', '文件已变化'],
    })))
  const single = videoDeletionNotice(await api.deleteVideo('a', true), true)
  assert.equal(single.type, 'warning')
  assert.match(single.message, /删除 1 条记录.*本地文件 0 个.*文件发生变化/)
  const batch = videoDeletionNotice(await api.batchDeleteVideos(['a', 'b', 'c', 'd'], true), true)
  assert.equal(batch.type, 'warning')
  assert.match(batch.message, /删除 3 条记录.*本地文件 1 个.*跳过 1 条.*2 项错误.*文件占用/)
  const success = videoDeletionNotice({ deleted: true, deleted_local_file: false }, false)
  assert.equal(success.type, 'info')
  assert.doesNotMatch(success.message, /本地文件|错误/)
})
