import type { SiteKey, SubscriptionItem, TargetRecord } from '../types/api'

// Keep these identity buckets in sync with TARGET_IDENTITY_TYPE in db/schema.rs.
function key(site: SiteKey, type: string, username: string) {
  let kind = type.trim().toLowerCase()
  if (kind === 'pornstar') kind = site === 'xhamster' ? 'creator' : 'model'
  if (kind === 'user') kind = 'users'
  return `${kind}:${username.trim().toLowerCase()}`
}

export function subscriptionTargetLookup(site: SiteKey, targets: TargetRecord[]) {
  const index = new Map<string, TargetRecord>()
  for (const target of targets) {
    if ((target.site || 'pornhub') !== site || !target.username.trim()) continue
    if (target.target_type === 'liked' || target.target_type === 'favorites') continue
    index.set(key(site, target.target_type, target.username), target)
  }
  return (sub: SubscriptionItem) => {
    const matches: TargetRecord[] = []
    const primary = index.get(key(site, sub.type, sub.username))
    if (primary) matches.push(primary)
    if (site === 'xhamster' && (sub.type === 'creator' || sub.type === 'pornstar') && sub.bound_username) {
      const bound = index.get(key(site, 'users', sub.bound_username))
      if (bound) matches.push(bound)
    }
    return matches
  }
}
