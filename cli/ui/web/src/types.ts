export interface NamespacePolicy {
  name: string
  durability: string
  flush_interval_ms: number
  default_ttl_ms: number
}

export interface ReactorMetrics {
  index: number
  fields: Record<string, string>
  cpu: number
  keys: number
  accepted: number
  forwarded: number
  storage_refusals: number
}

export interface InfoSection {
  name: string
  fields: Record<string, string>
  order: string[]
}

export interface InfoSnapshot {
  raw: string
  fields: Record<string, string>
  sections: InfoSection[]
  namespaces: NamespacePolicy[]
  reactors: ReactorMetrics[]
  version: string
  durability: string
  read_only: boolean
  recovery_id?: string
  native_mtls: boolean
  cluster_enabled: boolean
  cluster_node_id: number
  cluster_g0_voter: number
  cluster_g0_leader: boolean
  cluster_g0_raft: boolean
  cluster_auto_failover: boolean
  cluster_topology_epoch: number
  cluster_known_nodes: number
  cluster_partitions: number
  cluster_slot_scheme?: string
  connected_clients: number
  total_commands_processed: number
  rejected_commands: number
  storage_refusals: number
  key_limit_refusals: number
  keys: number
  key_limit_per_shard: number
  logical_bytes: number
  cache_mib: number
  cache_page_hits: number
  cache_page_misses: number
  cache_hit_rate_pct: number
  pages_read: number
  pages_written: number
  commit_generations: number
  checkpoints: number
  ring_enabled: boolean
  reactor_enabled: boolean
  shards: number
  reactor_queue_depth: number
  reactor_queue_peak: number
  hardware_crc32c: boolean
  repl_enabled: boolean
  repl_role?: string
  repl_epoch: number
  repl_last_lsn: number
  repl_durable_lsn: number
  repl_committed_lsn: number
  repl_isr_size: number
  repl_connected_peers: number
  repl_transport_tls: boolean
}

export interface G0Node {
  node_id: number
  host: string
  client_port: number
  repl_port: number
  owner_cores: number
  alive: boolean
  heartbeat_ms: number
}

export interface G0Partition {
  partition_id: number
  slot_start: number
  slot_end: number
  epoch: number
  primary_node: number
  owner_core: number
  replicas: number[]
  isr: number[]
  lease_until_ms: number
}

export interface G0Topology {
  topology_epoch: number
  scheme: string
  slots: number
  partition_count: number
  rf: number
  nodes: G0Node[]
  namespaces: NamespacePolicy[]
  partitions: G0Partition[]
}

export interface ClusterInfo {
  state: string
  slots_assigned: number
  slots_ok: number
  slots_pfail: number
  slots_fail: number
  known_nodes: number
  size: number
  current_epoch: number
  my_epoch: number
  raw: Record<string, string>
}

export interface ClusterNode {
  id: string
  endpoint: string
  flags: string[]
  master_id: string
  last_pong_ms: number
  epoch: number
  link_state: string
  slot_ranges?: string[]
}

export interface SnapshotPayload {
  timestamp_ms: number
  connected: boolean
  endpoint: string
  active_profile?: string
  tls_enabled: boolean
  latency_ms: number
  error?: string
  info?: InfoSnapshot
  config?: Record<string, string>
  cluster_info?: ClusterInfo
  cluster_nodes?: ClusterNode[]
  topology?: G0Topology
}

export interface PublicProfile {
  name: string
  host: string
  port: number
  user?: string
  has_password: boolean
  tls_ca?: string
  tls_cert?: string
  tls_key?: string
  tls_server_name?: string
  tls_enabled: boolean
  cluster_routing: boolean
  read_only: boolean
  description?: string
  is_default: boolean
}

export interface ConnectionInfo {
  host: string
  port: number
  user?: string
  has_password: boolean
  tls_ca?: string
  tls_cert?: string
  tls_key?: string
  tls_server_name?: string
  tls_enabled: boolean
  cluster_routing: boolean
  read_only: boolean
  active_profile?: string
}

export interface CommandSpec {
  name: string
  syntax: string
  category: string
  description: string
}

export interface ExecResponse {
  ok: boolean
  error?: string
  args?: string[]
  value?: { kind: string; str?: string; int?: number; array?: unknown[] }
  native?: unknown
  formatted?: string
  latency_ms?: number
  endpoint?: string
  redirected?: boolean
  redirect?: string
  attempts?: number
  annotation?: Record<string, unknown> | null
}

export interface TelemetryPoint {
  ts: number
  opsPerSec: number
  cacheHitPct: number
  pagesReadPerSec: number
  pagesWrittenPerSec: number
  keys: number
  latencyMs: number
}

export interface BucketCount {
  label: string
  count: number
  bytes?: number
}

export interface DatasetProfile {
  total_keys: number
  total_bytes: number
  expiring_keys: number
  persistent_keys: number
  namespaces: BucketCount[]
  value_types: BucketCount[]
  ttl_buckets: BucketCount[]
  size_buckets: BucketCount[]
  json_paths: string[]
  nodes_queried: string[]
  truncated: boolean
  scanned_at_ms: number
}

export interface ColumnMeta {
  name: string
  type: 'string' | 'number' | 'boolean' | 'json' | 'null'
}

export interface ChartSuggestion {
  type: 'bar' | 'donut' | 'line' | 'scatter' | 'table'
  x_field?: string
  y_field?: string
}

export interface QueryResult {
  sql: string
  columns: ColumnMeta[]
  rows: unknown[][]
  total_scanned: number
  total_matched: number
  returned_rows: number
  truncated: boolean
  nodes_queried: string[]
  elapsed_ms: number
  scan_ms: number
  cached: boolean
  suggested_chart: ChartSuggestion
  profile?: DatasetProfile
}

export interface FieldSchema {
  path: string
  types: string[]
  count: number
  presence_pct: number
  distinct_count: number
  sample_values: string[]
  min_num?: number
  max_num?: number
}

export interface NamespaceSummary {
  name: string
  configured: boolean
  durability?: string
  flush_interval_ms: number
  default_ttl_ms: number
  keys: number
  bytes: number
  avg_bytes: number
  expiring_keys: number
  persistent_keys: number
  value_types: BucketCount[]
  fields: FieldSchema[]
}

export interface DatabaseSummary {
  name: string
  index: number
  mode: string
  durability: string
  keys: number
  bytes: number
  namespace_count: number
  shards: number
  partitions: number
  nodes: number
}

export interface Catalog {
  database: DatabaseSummary
  namespaces: NamespaceSummary[]
  nodes_queried: string[]
  scanned_at_ms: number
  truncated: boolean
}
