import React, { useMemo, useState } from 'react'
import {
  Activity,
  Copy,
  Cpu,
  Database,
  HardDrive,
  Layers,
  Search,
  Server,
  Zap,
} from 'lucide-react'
import type { SnapshotPayload, TelemetryPoint } from '../types'
import { SparkChart } from './SparkChart'

interface OverviewPageProps {
  snapshot: SnapshotPayload | null
  history: TelemetryPoint[]
}

function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`
  const units = ['KiB', 'MiB', 'GiB', 'TiB']
  let v = bytes / 1024
  let i = 0
  while (v >= 1024 && i < units.length - 1) {
    v /= 1024
    i++
  }
  return `${v.toFixed(2)} ${units[i]}`
}

function formatDurationMs(ms: number): string {
  if (!ms) return 'No default TTL'
  if (ms % 86400000 === 0) return `${ms / 86400000}d`
  if (ms % 3600000 === 0) return `${ms / 3600000}h`
  if (ms % 60000 === 0) return `${ms / 60000}m`
  if (ms % 1000 === 0) return `${ms / 1000}s`
  return `${ms}ms`
}

export const OverviewPage: React.FC<OverviewPageProps> = ({ snapshot, history }) => {
  const [inspectorTab, setInspectorTab] = useState<'info' | 'config'>('info')
  const [selectedSection, setSelectedSection] = useState<string>('ALL')
  const [filterText, setFilterText] = useState('')
  const [copied, setCopied] = useState(false)

  const info = snapshot?.info
  const infoSections = info?.sections ?? []
  const infoNamespaces = info?.namespaces ?? []
  const infoReactors = info?.reactors ?? []
  const latest = history.length > 0 ? history[history.length - 1] : null
  const timestamps = useMemo(() => history.map((p) => p.ts), [history])

  const filteredInfoRows = useMemo(() => {
    if (!info) return []
    const q = filterText.trim().toLowerCase()
    const rows: Array<{ section: string; key: string; value: string }> = []
    for (const sec of infoSections) {
      if (selectedSection !== 'ALL' && sec.name !== selectedSection) continue
      for (const k of sec.order ?? []) {
        const v = sec.fields?.[k] ?? ''
        if (!q || k.toLowerCase().includes(q) || v.toLowerCase().includes(q)) {
          rows.push({ section: sec.name, key: k, value: v })
        }
      }
    }
    return rows
  }, [info, infoSections, selectedSection, filterText])

  const configRows = useMemo(() => {
    const conf = snapshot?.config ?? {}
    const q = filterText.trim().toLowerCase()
    return Object.entries(conf)
      .sort(([a], [b]) => a.localeCompare(b))
      .filter(([k, v]) => !q || k.toLowerCase().includes(q) || v.toLowerCase().includes(q))
  }, [snapshot?.config, filterText])

  const copyRawInfo = () => {
    if (!info?.raw) return
    navigator.clipboard.writeText(info.raw)
    setCopied(true)
    setTimeout(() => setCopied(false), 1500)
  }

  return (
    <div className="page-stack">
      <div className="section-header">
        <div>
          <h1 className="section-title">Live Telemetry &amp; Overview</h1>
          <p className="section-sub">
            Real-time storage engine, cache, reactor, namespace, and replication metrics from{' '}
            <span className="mono">{snapshot?.endpoint ?? '—'}</span>
          </p>
        </div>
        {info && (
          <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap' }}>
            <span className="badge amber">durability: {info.durability || 'unknown'}</span>
            {info.ring_enabled && <span className="badge sky">circular ring</span>}
            {info.reactor_enabled && <span className="badge violet">reactor ×{info.shards || 1}</span>}
            {info.hardware_crc32c && <span className="badge emerald">hw crc32c</span>}
            {info.read_only && <span className="badge rose">read-only recovery</span>}
          </div>
        )}
      </div>

      {!snapshot?.connected && (
        <div className="alert error">
          <span>
            <strong>Disconnected:</strong> {snapshot?.error || 'Unable to reach TowerDB server.'}
          </span>
        </div>
      )}

      {/* Hero KPI Strip */}
      <div className="kpi-grid">
        <div className="kpi-card">
          <div className="kpi-label">
            <span>Live Keys</span>
            <Database size={14} color="#f59e0b" />
          </div>
          <div className="kpi-value">{info ? info.keys.toLocaleString() : '—'}</div>
          <div className="kpi-meta mono">
            {info ? `${formatBytes(info.logical_bytes)} logical` : 'waiting...'}
          </div>
        </div>

        <div className="kpi-card">
          <div className="kpi-label">
            <span>Throughput</span>
            <Zap size={14} color="#38bdf8" />
          </div>
          <div className="kpi-value">
            {latest ? `${Math.round(latest.opsPerSec).toLocaleString()}` : '—'}
            <span style={{ fontSize: 13, fontWeight: 500, color: 'var(--text-muted)', marginLeft: 4 }}>
              cmd/s
            </span>
          </div>
          <div className="kpi-meta mono">
            {info ? `${info.total_commands_processed.toLocaleString()} total` : '—'}
          </div>
        </div>

        <div className="kpi-card">
          <div className="kpi-label">
            <span>Cache Hit Ratio</span>
            <Activity size={14} color="#10b981" />
          </div>
          <div className="kpi-value">
            {info
              ? info.cache_page_hits + info.cache_page_misses > 0
                ? `${info.cache_hit_rate_pct.toFixed(1)}%`
                : 'N/A'
              : '—'}
          </div>
          <div className="kpi-meta mono">
            {info
              ? `${info.cache_mib} MiB (${info.cache_page_hits.toLocaleString()} hits / ${info.cache_page_misses.toLocaleString()} miss)`
              : '—'}
          </div>
        </div>

        <div className="kpi-card">
          <div className="kpi-label">
            <span>Storage Pages</span>
            <HardDrive size={14} color="#a78bfa" />
          </div>
          <div className="kpi-value">
            {info ? `${info.pages_read.toLocaleString()} / ${info.pages_written.toLocaleString()}` : '—'}
          </div>
          <div className="kpi-meta mono">
            {info ? `read / written · ${info.commit_generations.toLocaleString()} commits` : '—'}
          </div>
        </div>

        <div className="kpi-card">
          <div className="kpi-label">
            <span>Clients &amp; Health</span>
            <Server size={14} color={info && info.storage_refusals > 0 ? '#f43f5e' : '#10b981'} />
          </div>
          <div className="kpi-value">{info ? info.connected_clients : '—'}</div>
          <div className="kpi-meta mono">
            {info
              ? `refusals: ${info.storage_refusals} · rejected: ${info.rejected_commands} · ${snapshot?.latency_ms.toFixed(2)}ms`
              : '—'}
          </div>
        </div>
      </div>

      {/* Rolling Real-Time Charts */}
      <div className="charts-grid">
        <SparkChart
          title="Command Rate"
          subtitle="Live commands/sec derived from total_commands_processed"
          unit=" /s"
          timestamps={timestamps}
          series={[
            { label: 'Commands/s', color: '#f59e0b', values: history.map((p) => p.opsPerSec) },
          ]}
        />
        <SparkChart
          title="Storage Page I/O Rate"
          subtitle="4 KiB pages read & written per second"
          unit=" pg/s"
          timestamps={timestamps}
          series={[
            { label: 'Read/s', color: '#38bdf8', values: history.map((p) => p.pagesReadPerSec) },
            { label: 'Write/s', color: '#a78bfa', values: history.map((p) => p.pagesWrittenPerSec) },
          ]}
        />
        <SparkChart
          title="Page Cache Hit Rate"
          subtitle="Cumulative page cache hit percentage"
          unit="%"
          maxFixed={100}
          timestamps={timestamps}
          series={[
            { label: 'Hit %', color: '#10b981', values: history.map((p) => p.cacheHitPct) },
          ]}
        />
        <SparkChart
          title="Probe Latency"
          subtitle="End-to-end RESP INFO round-trip time"
          unit=" ms"
          timestamps={timestamps}
          series={[
            { label: 'RTT', color: '#fb7185', values: history.map((p) => p.latencyMs) },
          ]}
        />
      </div>

      {/* Replication summary strip if enabled */}
      {info?.repl_enabled && (
        <div className="card">
          <div className="card-header">
            <div className="card-title">
              <Layers size={15} color="#38bdf8" />
              Primary-Backup Replication Status
            </div>
            <div style={{ display: 'flex', gap: 8 }}>
              <span className={`badge ${info.repl_role === 'primary' ? 'amber' : 'sky'}`}>
                role: {info.repl_role}
              </span>
              {info.repl_transport_tls && <span className="badge emerald">TLS 1.3 mTLS mesh</span>}
            </div>
          </div>
          <div className="kpi-grid" style={{ gridTemplateColumns: 'repeat(auto-fit, minmax(150px, 1fr))' }}>
            <div>
              <div className="kpi-label">Epoch</div>
              <div className="mono" style={{ fontSize: 18, fontWeight: 700 }}>{info.repl_epoch}</div>
            </div>
            <div>
              <div className="kpi-label">Last LSN</div>
              <div className="mono" style={{ fontSize: 18, fontWeight: 700 }}>{info.repl_last_lsn}</div>
            </div>
            <div>
              <div className="kpi-label">Durable LSN</div>
              <div className="mono" style={{ fontSize: 18, fontWeight: 700 }}>{info.repl_durable_lsn}</div>
            </div>
            <div>
              <div className="kpi-label">Committed LSN</div>
              <div className="mono" style={{ fontSize: 18, fontWeight: 700 }}>{info.repl_committed_lsn}</div>
            </div>
            <div>
              <div className="kpi-label">ISR Size / Peers</div>
              <div className="mono" style={{ fontSize: 18, fontWeight: 700 }}>
                {info.repl_isr_size} / {info.repl_connected_peers}
              </div>
            </div>
          </div>
        </div>
      )}

      {/* Namespaces */}
      {info && infoNamespaces.length > 0 && (
        <div className="card">
          <div className="card-header">
            <div className="card-title">
              <Layers size={15} color="#f59e0b" />
              Configured Namespace Policies ({infoNamespaces.length})
            </div>
          </div>
          <div className="kpi-grid" style={{ gridTemplateColumns: 'repeat(auto-fit, minmax(230px, 1fr))' }}>
            {infoNamespaces.map((ns) => (
              <div
                key={ns.name}
                style={{
                  background: 'var(--bg-elev)',
                  border: '1px solid var(--border)',
                  borderRadius: 8,
                  padding: 12,
                  display: 'flex',
                  flexDirection: 'column',
                  gap: 6,
                }}
              >
                <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between' }}>
                  <span className="mono" style={{ fontWeight: 700 }}>{ns.name}:</span>
                  <span
                    className={`badge ${
                      ns.durability === 'durable'
                        ? 'emerald'
                        : ns.durability === 'periodic'
                          ? 'amber'
                          : 'sky'
                    }`}
                  >
                    {ns.durability}
                  </span>
                </div>
                <div className="mono" style={{ fontSize: 12, color: 'var(--text-muted)' }}>
                  flush: {ns.flush_interval_ms}ms · ttl: {formatDurationMs(ns.default_ttl_ms)}
                </div>
              </div>
            ))}
          </div>
        </div>
      )}

      {/* Per-Reactor Breakdown */}
      {info && infoReactors.length > 0 && (
        <div className="card">
          <div className="card-header">
            <div className="card-title">
              <Cpu size={15} color="#a78bfa" />
              Per-Reactor Shard Breakdown ({infoReactors.length})
            </div>
          </div>
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Reactor</th>
                  <th>CPU</th>
                  <th>Keys</th>
                  <th>Accepted</th>
                  <th>Forwarded</th>
                  <th>Storage Refusals</th>
                  <th>Extra Metrics</th>
                </tr>
              </thead>
              <tbody>
                {infoReactors.map((r) => (
                  <tr key={r.index}>
                    <td className="mono" style={{ fontWeight: 700 }}>reactor_{r.index}</td>
                    <td className="mono">{r.cpu >= 0 ? r.cpu : '—'}</td>
                    <td className="mono">{r.keys.toLocaleString()}</td>
                    <td className="mono">{r.accepted.toLocaleString()}</td>
                    <td className="mono">{r.forwarded.toLocaleString()}</td>
                    <td className="mono" style={{ color: r.storage_refusals > 0 ? '#fb7185' : undefined }}>
                      {r.storage_refusals.toLocaleString()}
                    </td>
                    <td className="mono" style={{ fontSize: 11.5, color: 'var(--text-muted)' }}>
                      {Object.keys(r.fields).length} counters
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {/* INFO & CONFIG Explorer */}
      <div className="card">
        <div className="card-header" style={{ flexWrap: 'wrap' }}>
          <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
            <div className="tabs">
              <button
                className={`tab-btn ${inspectorTab === 'info' ? 'active' : ''}`}
                onClick={() => setInspectorTab('info')}
              >
                INFO Explorer ({info ? Object.keys(info.fields).length : 0})
              </button>
              <button
                className={`tab-btn ${inspectorTab === 'config' ? 'active' : ''}`}
                onClick={() => setInspectorTab('config')}
              >
                CONFIG GET * ({Object.keys(snapshot?.config ?? {}).length})
              </button>
            </div>
            {inspectorTab === 'info' && info && infoSections.length > 1 && (
              <div className="tabs">
                <button
                  className={`tab-btn ${selectedSection === 'ALL' ? 'active' : ''}`}
                  onClick={() => setSelectedSection('ALL')}
                >
                  All
                </button>
                {infoSections.map((s) => (
                  <button
                    key={s.name}
                    className={`tab-btn ${selectedSection === s.name ? 'active' : ''}`}
                    onClick={() => setSelectedSection(s.name)}
                  >
                    {s.name}
                  </button>
                ))}
              </div>
            )}
          </div>

          <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
            <div style={{ position: 'relative' }}>
              <Search
                size={13}
                style={{ position: 'absolute', left: 9, top: '50%', transform: 'translateY(-50%)', color: 'var(--text-dim)' }}
              />
              <input
                className="input"
                style={{ paddingLeft: 28, width: 220 }}
                placeholder="Filter keys or values..."
                value={filterText}
                onChange={(e) => setFilterText(e.target.value)}
              />
            </div>
            {inspectorTab === 'info' && (
              <button className="btn btn-sm" onClick={copyRawInfo}>
                <Copy size={13} />
                {copied ? 'Copied' : 'Copy Raw'}
              </button>
            )}
          </div>
        </div>

        <div className="table-wrap" style={{ maxHeight: 360, overflowY: 'auto' }}>
          <table className="data-table">
            <thead>
              <tr>
                {inspectorTab === 'info' && <th>Section</th>}
                <th>Field</th>
                <th>Value</th>
              </tr>
            </thead>
            <tbody>
              {inspectorTab === 'info' ? (
                filteredInfoRows.map((row, idx) => (
                  <tr key={`${row.section}-${row.key}-${idx}`}>
                    <td>
                      <span className="badge">{row.section}</span>
                    </td>
                    <td className="mono" style={{ color: '#cbd5e1' }}>{row.key}</td>
                    <td className="mono" style={{ color: '#fbbf24' }}>{row.value}</td>
                  </tr>
                ))
              ) : (
                configRows.map(([k, v]) => (
                  <tr key={k}>
                    <td className="mono" style={{ color: '#cbd5e1' }}>{k}</td>
                    <td className="mono" style={{ color: '#38bdf8' }}>{v || '""'}</td>
                  </tr>
                ))
              )}
              {inspectorTab === 'info' && filteredInfoRows.length === 0 && (
                <tr>
                  <td colSpan={3} style={{ textAlign: 'center', color: 'var(--text-muted)', padding: 20 }}>
                    No matching INFO fields.
                  </td>
                </tr>
              )}
              {inspectorTab === 'config' && configRows.length === 0 && (
                <tr>
                  <td colSpan={2} style={{ textAlign: 'center', color: 'var(--text-muted)', padding: 20 }}>
                    No matching CONFIG entries.
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  )
}
