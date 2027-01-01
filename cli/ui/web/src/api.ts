import type {
  Catalog,
  CommandSpec,
  ConnectionInfo,
  DatasetProfile,
  ExecResponse,
  PublicProfile,
  QueryResult,
  SnapshotPayload,
} from './types'

async function reqJSON<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(url, {
    ...init,
    headers: {
      'Content-Type': 'application/json',
      ...(init?.headers ?? {}),
    },
  })
  const data = await res.json().catch(() => ({}))
  if (!res.ok) {
    throw new Error((data as { error?: string }).error || `HTTP ${res.status}`)
  }
  return data as T
}

export const api = {
  snapshot: () => reqJSON<SnapshotPayload>('/api/snapshot'),
  commands: () => reqJSON<{ commands: CommandSpec[] }>('/api/commands'),
  getConnection: () => reqJSON<ConnectionInfo>('/api/connection'),
  setConnection: (body: Record<string, unknown>) =>
    reqJSON<ConnectionInfo>('/api/connection', { method: 'POST', body: JSON.stringify(body) }),
  testConnection: (body: Record<string, unknown>) =>
    reqJSON<{
      ok: boolean
      error?: string
      reply?: string
      latency_ms: number
      version?: string
      durability?: string
      cluster_enabled?: boolean
      read_only?: boolean
    }>('/api/connection/test', { method: 'POST', body: JSON.stringify(body) }),

  listProfiles: () =>
    reqJSON<{ profiles: PublicProfile[]; default: string; active_profile: string; path: string }>(
      '/api/profiles',
    ),
  saveProfile: (body: Record<string, unknown>) =>
    reqJSON<{ profiles: PublicProfile[]; default: string }>('/api/profiles', {
      method: 'POST',
      body: JSON.stringify(body),
    }),
  deleteProfile: (name: string) =>
    reqJSON<{ profiles: PublicProfile[]; default: string }>(
      `/api/profiles/${encodeURIComponent(name)}`,
      { method: 'DELETE' },
    ),
  setDefaultProfile: (name: string) =>
    reqJSON<{ profiles: PublicProfile[]; default: string }>(
      `/api/profiles/${encodeURIComponent(name)}/default`,
      { method: 'POST' },
    ),
  activateProfile: (name: string) =>
    reqJSON<ConnectionInfo>(`/api/profiles/${encodeURIComponent(name)}/activate`, {
      method: 'POST',
    }),

  exec: (body: { command: string; cluster_routing: boolean; read_only: boolean }) =>
    reqJSON<ExecResponse>('/api/exec', { method: 'POST', body: JSON.stringify(body) }),

  clusterRebalance: (body: {
    partition_id: number
    new_primary: number
    owner_core: number
    force: boolean
  }) => reqJSON<Record<string, unknown>>('/api/cluster/rebalance', { method: 'POST', body: JSON.stringify(body) }),
  clusterFailover: (body: { partition_id: number; new_primary: number; force: boolean }) =>
    reqJSON<Record<string, unknown>>('/api/cluster/failover', { method: 'POST', body: JSON.stringify(body) }),
  clusterDrain: (node_id: number) =>
    reqJSON<{ ok: boolean; node_id: number; moved: number; moves: Array<{ partition_id: number; from_node: number; to_node: number; epoch: string }> }>(
      '/api/cluster/drain',
      { method: 'POST', body: JSON.stringify({ node_id }) },
    ),
  clusterAddReplica: (partition_id: number, node_id: number) =>
    reqJSON<Record<string, unknown>>('/api/cluster/add-replica', {
      method: 'POST',
      body: JSON.stringify({ partition_id, node_id }),
    }),
  clusterRemoveReplica: (partition_id: number, node_id: number) =>
    reqJSON<Record<string, unknown>>('/api/cluster/remove-replica', {
      method: 'POST',
      body: JSON.stringify({ partition_id, node_id }),
    }),
  clusterSplit: (src_partition: number, split_slot?: number) =>
    reqJSON<{ ok: boolean; new_partition: string }>('/api/cluster/split', {
      method: 'POST',
      body: JSON.stringify({ src_partition, ...(split_slot !== undefined ? { split_slot } : {}) }),
    }),
  clusterMigrateSlots: (body: {
    src_partition: number
    dst_partition: number
    slot_lo: number
    slot_hi: number
  }) =>
    reqJSON<{
      ok: boolean
      result: {
        src_partition: number
        dst_partition: number
        slot_lo: number
        slot_hi: number
        frames: number
        imported: number
        pruned: number
      }
    }>('/api/cluster/migrate-slots', { method: 'POST', body: JSON.stringify(body) }),

  maintenanceCommit: () =>
    reqJSON<{ ok: boolean; reply: string }>('/api/maintenance/commit', { method: 'POST' }),
  maintenanceCheckpoint: (routing_key: string) =>
    reqJSON<{ ok: boolean; reply: string }>('/api/maintenance/checkpoint', {
      method: 'POST',
      body: JSON.stringify({ routing_key }),
    }),
  maintenanceTLSReload: () =>
    reqJSON<{ ok: boolean; reply: string }>('/api/maintenance/tls-reload', { method: 'POST' }),

  exportBackup: async () => {
    const res = await fetch('/api/backup/export')
    if (!res.ok) {
      const data = await res.json().catch(() => ({}))
      throw new Error((data as { error?: string }).error || `HTTP ${res.status}`)
    }
    const blob = await res.blob()
    const disp = res.headers.get('Content-Disposition') || ''
    const match = disp.match(/filename="([^"]+)"/)
    const filename = match ? match[1] : 'towerdb-backup.twrbak'
    return {
      blob,
      filename,
      frames: Number(res.headers.get('X-Tower-Frames') || 0),
      records: Number(res.headers.get('X-Tower-Records') || 0),
      bytes: Number(res.headers.get('X-Tower-Bytes') || blob.size),
    }
  },

  importBackup: async (file: File) => {
    const fd = new FormData()
    fd.append('file', file)
    const res = await fetch('/api/backup/import', { method: 'POST', body: fd })
    const data = await res.json().catch(() => ({}))
    if (!res.ok) {
      throw new Error((data as { error?: string }).error || `HTTP ${res.status}`)
    }
    return data as { ok: boolean; frames: number; records: number }
  },

  query: (body: { sql: string; refresh?: boolean; max_records?: number; include_profile?: boolean }) =>
    reqJSON<QueryResult>('/api/query', { method: 'POST', body: JSON.stringify(body) }),

  queryProfile: (refresh = false) =>
    reqJSON<{ profile: DatasetProfile; scan_ms: number; cached: boolean }>(
      `/api/query/profile?refresh=${refresh ? '1' : '0'}`,
    ),

  exportQuery: async (sql: string, format: 'csv' | 'json') => {
    const res = await fetch('/api/query/export', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ sql, format }),
    })
    if (!res.ok) {
      const data = await res.json().catch(() => ({}))
      throw new Error((data as { error?: string }).error || `HTTP ${res.status}`)
    }
    const blob = await res.blob()
    const disp = res.headers.get('Content-Disposition') || ''
    const match = disp.match(/filename="([^"]+)"/)
    return { blob, filename: match ? match[1] : `towerdb-query.${format}` }
  },

  catalog: (refresh = false) =>
    reqJSON<{ catalog: Catalog; scan_ms: number; cached: boolean }>(
      `/api/catalog?refresh=${refresh ? '1' : '0'}`,
    ),

  configureNamespacePolicy: (body: {
    name: string
    durability: string
    flush_interval_ms: number
    default_ttl_ms: number
  }) =>
    reqJSON<{ ok: boolean; name: string; reply: string }>('/api/catalog/namespace-policy', {
      method: 'POST',
      body: JSON.stringify(body),
    }),

  putRecord: (body: { key: string; value: string; ttl_sec?: number; keep_ttl?: boolean }) =>
    reqJSON<{ ok: boolean; reply: string; latency_ms: number }>('/api/catalog/record', {
      method: 'POST',
      body: JSON.stringify(body),
    }),

  deleteRecord: (key: string) =>
    reqJSON<{ ok: boolean; deleted: number }>('/api/catalog/record', {
      method: 'DELETE',
      body: JSON.stringify({ key }),
    }),

  touchRecordTTL: (key: string, ttl_sec: number) =>
    reqJSON<{ ok: boolean; updated: number }>('/api/catalog/record/touch-ttl', {
      method: 'POST',
      body: JSON.stringify({ key, ttl_sec }),
    }),
}
