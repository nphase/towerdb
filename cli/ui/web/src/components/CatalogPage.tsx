import React, { useCallback, useEffect, useMemo, useState } from 'react'
import {
  BarChart3,
  Clock,
  Database,
  Edit3,
  FolderKanban,
  Layers,
  Plus,
  RefreshCw,
  Search,
  Settings2,
  Sparkles,
  Table2,
  Trash2,
  X,
} from 'lucide-react'
import { api } from '../api'
import type { Catalog, NamespaceSummary, QueryResult } from '../types'

interface CatalogPageProps {
  endpoint: string
  clusterEnabled: boolean
  onOpenQuery: (sql: string) => void
}

type DetailTab = 'schema' | 'records' | 'policy'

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

function escapeSQL(s: string): string {
  return s.replace(/'/g, "''")
}

export const CatalogPage: React.FC<CatalogPageProps> = ({
  endpoint,
  clusterEnabled,
  onOpenQuery,
}) => {
  const [catalog, setCatalog] = useState<Catalog | null>(null)
  const [scanMs, setScanMs] = useState<number>(0)
  const [loading, setLoading] = useState<boolean>(false)
  const [error, setError] = useState<string | null>(null)
  const [banner, setBanner] = useState<{ kind: 'success' | 'error'; text: string } | null>(null)

  const [nsFilter, setNsFilter] = useState('')
  const [selectedNSName, setSelectedNSName] = useState<string | null>(null) // null = db0 overview
  const [detailTab, setDetailTab] = useState<DetailTab>('schema')

  // Records preview for selected namespace
  const [recordsRes, setRecordsRes] = useState<QueryResult | null>(null)
  const [recordsLoading, setRecordsLoading] = useState(false)
  const [recordSearch, setRecordSearch] = useState('')

  // Record Create/Edit Modal
  const [recordModal, setRecordModal] = useState<{
    mode: 'create' | 'edit'
    key: string
    value: string
    ttlSec: string
    keepTTL: boolean
  } | null>(null)

  // Policy Config Modal (G0.CONFIGURE_NS)
  const [policyModal, setPolicyModal] = useState<{
    name: string
    durability: string
    flushMs: number
    defaultTTLMs: number
  } | null>(null)

  // Touch TTL Modal
  const [ttlModal, setTtlModal] = useState<{ key: string; ttlSec: string } | null>(null)
  const [busy, setBusy] = useState(false)

  const loadCatalog = useCallback(async (refresh = false) => {
    setLoading(true)
    setError(null)
    try {
      const res = await api.catalog(refresh)
      setCatalog(res.catalog)
      setScanMs(res.scan_ms)
      setSelectedNSName((prev) => {
        if (prev === null) return res.catalog.namespaces.length > 0 ? res.catalog.namespaces[0].name : null
        const stillExists = res.catalog.namespaces.some((n) => n.name === prev)
        return stillExists ? prev : null
      })
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err))
    } finally {
      setLoading(false)
    }
  }, [])

  useEffect(() => {
    loadCatalog(false)
  }, [endpoint, loadCatalog])

  const selectedNS: NamespaceSummary | null = useMemo(() => {
    if (!catalog || !selectedNSName) return null
    return catalog.namespaces.find((n) => n.name === selectedNSName) ?? null
  }, [catalog, selectedNSName])

  const loadRecords = useCallback(
    async (ns: NamespaceSummary | null, refresh = false) => {
      if (!ns) {
        setRecordsRes(null)
        return
      }
      setRecordsLoading(true)
      try {
        const promotedFields = (ns.fields ?? []).slice(0, 4).map((f) => `${f.path}`)
        const selectCols = ['key', ...promotedFields, 'bytes', 'ttl_sec', 'slot', 'node', 'value'].join(', ')
        const whereClause =
          ns.name === '(default)'
            ? `WHERE namespace = ''`
            : `WHERE namespace = '${escapeSQL(ns.name)}'`
        const sql = `SELECT ${selectCols} FROM * ${whereClause} ORDER BY key ASC LIMIT 200`
        const res = await api.query({ sql, refresh, include_profile: false })
        setRecordsRes(res)
      } catch (err) {
        setError(err instanceof Error ? err.message : String(err))
      } finally {
        setRecordsLoading(false)
      }
    },
    [],
  )

  useEffect(() => {
    if (selectedNS && detailTab === 'records') {
      loadRecords(selectedNS, false)
    }
  }, [selectedNS, detailTab, loadRecords])

  const filteredNamespaces = useMemo(() => {
    const list = catalog?.namespaces ?? []
    const q = nsFilter.trim().toLowerCase()
    if (!q) return list
    return list.filter((n) => n.name.toLowerCase().includes(q))
  }, [catalog?.namespaces, nsFilter])

  const filteredRecords = useMemo(() => {
    const rows = recordsRes?.rows ?? []
    const q = recordSearch.trim().toLowerCase()
    if (!q) return rows
    return rows.filter((row) =>
      row.some((cell) => cell !== null && cell !== undefined && String(cell).toLowerCase().includes(q)),
    )
  }, [recordsRes?.rows, recordSearch])

  const handleSaveRecord = async () => {
    if (!recordModal) return
    setBusy(true)
    setBanner(null)
    try {
      const ttlNum = recordModal.ttlSec.trim() ? Number(recordModal.ttlSec.trim()) : undefined
      await api.putRecord({
        key: recordModal.key.trim(),
        value: recordModal.value,
        ...(recordModal.keepTTL ? { keep_ttl: true } : ttlNum && ttlNum > 0 ? { ttl_sec: ttlNum } : {}),
      })
      setBanner({ kind: 'success', text: `Saved key "${recordModal.key.trim()}".` })
      setRecordModal(null)
      await loadCatalog(true)
      if (selectedNS) await loadRecords(selectedNS, true)
    } catch (err) {
      setBanner({ kind: 'error', text: err instanceof Error ? err.message : String(err) })
    } finally {
      setBusy(false)
    }
  }

  const handleDeleteKey = async (key: string) => {
    if (!window.confirm(`Delete key "${key}"?`)) return
    setBusy(true)
    setBanner(null)
    try {
      await api.deleteRecord(key)
      setBanner({ kind: 'success', text: `Deleted key "${key}".` })
      await loadCatalog(true)
      if (selectedNS) await loadRecords(selectedNS, true)
    } catch (err) {
      setBanner({ kind: 'error', text: err instanceof Error ? err.message : String(err) })
    } finally {
      setBusy(false)
    }
  }

  const handleTouchTTL = async () => {
    if (!ttlModal) return
    const sec = Number(ttlModal.ttlSec)
    if (!Number.isFinite(sec) || sec <= 0) return
    setBusy(true)
    setBanner(null)
    try {
      await api.touchRecordTTL(ttlModal.key, sec)
      setBanner({ kind: 'success', text: `Updated TTL on "${ttlModal.key}" to ${sec}s.` })
      setTtlModal(null)
      await loadCatalog(true)
      if (selectedNS) await loadRecords(selectedNS, true)
    } catch (err) {
      setBanner({ kind: 'error', text: err instanceof Error ? err.message : String(err) })
    } finally {
      setBusy(false)
    }
  }

  const handleSavePolicy = async () => {
    if (!policyModal) return
    setBusy(true)
    setBanner(null)
    try {
      await api.configureNamespacePolicy({
        name: policyModal.name.trim(),
        durability: policyModal.durability,
        flush_interval_ms: Number(policyModal.flushMs) || 0,
        default_ttl_ms: Number(policyModal.defaultTTLMs) || 0,
      })
      setBanner({
        kind: 'success',
        text: `Configured Group 0 policy for namespace "${policyModal.name.trim()}" (${policyModal.durability}).`,
      })
      const targetName = policyModal.name.trim()
      setPolicyModal(null)
      await loadCatalog(true)
      setSelectedNSName(targetName)
    } catch (err) {
      setBanner({ kind: 'error', text: err instanceof Error ? err.message : String(err) })
    } finally {
      setBusy(false)
    }
  }

  const openCreateRecordForNS = (nsName?: string) => {
    const prefix = nsName && nsName !== '(default)' ? `${nsName}:` : ''
    setRecordModal({
      mode: 'create',
      key: prefix,
      value: '{\n  \n}',
      ttlSec: '',
      keepTTL: false,
    })
  }

  return (
    <div className="page-stack">
      <div className="section-header">
        <div>
          <h1 className="section-title">Catalog &amp; Namespace Explorer</h1>
          <p className="section-sub">
            Browse logical database <span className="mono">db0</span>, key-prefix namespaces, configured policies, auto-inferred JSON schemas, and live records
          </p>
        </div>
        <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap' }}>
          <button
            className="btn btn-sm"
            onClick={() => openCreateRecordForNS(selectedNS?.name)}
          >
            <Plus size={13} /> New Record
          </button>
          {clusterEnabled && (
            <button
              className="btn btn-sm"
              onClick={() =>
                setPolicyModal({
                  name: selectedNS && selectedNS.name !== '(default)' ? selectedNS.name : '',
                  durability: selectedNS?.durability || 'durable',
                  flushMs: selectedNS?.flush_interval_ms || 0,
                  defaultTTLMs: selectedNS?.default_ttl_ms || 0,
                })
              }
            >
              <Settings2 size={13} /> Configure Namespace Policy
            </button>
          )}
          <button className="btn btn-sm" disabled={loading} onClick={() => loadCatalog(true)}>
            <RefreshCw size={13} /> {loading ? 'Scanning...' : 'Refresh'}
          </button>
        </div>
      </div>

      {error && (
        <div className="alert error">
          <span className="mono">{error}</span>
          <button className="btn btn-sm" onClick={() => setError(null)}>Dismiss</button>
        </div>
      )}
      {banner && (
        <div className={`alert ${banner.kind}`}>
          <span>{banner.text}</span>
          <button className="btn btn-sm" onClick={() => setBanner(null)}>Dismiss</button>
        </div>
      )}

      {/* Two-pane Database IDE Layout */}
      <div
        style={{
          display: 'grid',
          gridTemplateColumns: '270px minmax(0, 1fr)',
          gap: 16,
          alignItems: 'start',
        }}
      >
        {/* Left Catalog Tree */}
        <div className="card" style={{ padding: 12, display: 'flex', flexDirection: 'column', gap: 12 }}>
          <div style={{ fontSize: 11, fontWeight: 700, textTransform: 'uppercase', letterSpacing: '0.06em', color: 'var(--text-dim)' }}>
            Database
          </div>
          <button
            className={`nav-item ${selectedNSName === null ? 'active' : ''}`}
            style={{ width: '100%', justifyContent: 'space-between', padding: '8px 10px' }}
            onClick={() => setSelectedNSName(null)}
          >
            <span style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
              <Database size={15} />
              <span className="mono" style={{ fontWeight: 700 }}>db0</span>
            </span>
            <span className="badge mono">{catalog ? catalog.database.keys.toLocaleString() : '—'}</span>
          </button>

          <div style={{ borderTop: '1px solid var(--border)', paddingTop: 10, display: 'flex', flexDirection: 'column', gap: 8 }}>
            <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between' }}>
              <span style={{ fontSize: 11, fontWeight: 700, textTransform: 'uppercase', letterSpacing: '0.06em', color: 'var(--text-dim)' }}>
                Namespaces ({filteredNamespaces.length})
              </span>
              {catalog && (
                <span className="mono" style={{ fontSize: 11, color: 'var(--text-dim)' }}>
                  {scanMs.toFixed(1)}ms
                </span>
              )}
            </div>

            <div style={{ position: 'relative' }}>
              <Search
                size={12}
                style={{ position: 'absolute', left: 8, top: '50%', transform: 'translateY(-50%)', color: 'var(--text-dim)' }}
              />
              <input
                className="input mono"
                style={{ width: '100%', padding: '5px 8px 5px 25px', fontSize: 12 }}
                placeholder="Filter namespaces..."
                value={nsFilter}
                onChange={(e) => setNsFilter(e.target.value)}
              />
            </div>

            <div style={{ display: 'flex', flexDirection: 'column', gap: 3, maxHeight: 460, overflowY: 'auto' }}>
              {filteredNamespaces.map((ns) => {
                const active = selectedNSName === ns.name
                return (
                  <button
                    key={ns.name}
                    className={`nav-item ${active ? 'active' : ''}`}
                    style={{
                      width: '100%',
                      justifyContent: 'space-between',
                      padding: '8px 10px',
                      alignItems: 'center',
                    }}
                    onClick={() => setSelectedNSName(ns.name)}
                  >
                    <div style={{ display: 'flex', alignItems: 'center', gap: 7, minWidth: 0 }}>
                      <FolderKanban size={14} style={{ flexShrink: 0 }} />
                      <div style={{ minWidth: 0, textAlign: 'left' }}>
                        <div className="mono" style={{ fontSize: 12.5, fontWeight: 600, overflow: 'hidden', textOverflow: 'ellipsis' }}>
                          {ns.name}
                        </div>
                        <div style={{ fontSize: 10.5, color: 'var(--text-dim)' }}>
                          {ns.configured ? `policy: ${ns.durability}` : 'dynamic prefix'}
                          {ns.fields.length > 0 ? ` · ${ns.fields.length} fields` : ''}
                        </div>
                      </div>
                    </div>
                    <span className="badge mono" style={{ flexShrink: 0 }}>{ns.keys}</span>
                  </button>
                )
              })}
              {filteredNamespaces.length === 0 && (
                <div style={{ fontSize: 12, color: 'var(--text-dim)', padding: '14px 6px', textAlign: 'center' }}>
                  No namespaces found.
                </div>
              )}
            </div>
          </div>
        </div>

        {/* Right Detail Workspace */}
        <div style={{ display: 'flex', flexDirection: 'column', gap: 14, minWidth: 0 }}>
          {/* DB0 Overview Mode */}
          {selectedNS === null && catalog && (
            <>
              <div className="kpi-grid">
                <div className="kpi-card">
                  <div className="kpi-label">Database</div>
                  <div className="kpi-value mono">{catalog.database.name}</div>
                  <div className="kpi-meta mono">{catalog.database.mode} · {catalog.database.durability}</div>
                </div>
                <div className="kpi-card">
                  <div className="kpi-label">Namespaces</div>
                  <div className="kpi-value">{catalog.database.namespace_count}</div>
                  <div className="kpi-meta mono">key-prefix collections &amp; policies</div>
                </div>
                <div className="kpi-card">
                  <div className="kpi-label">Live Keys &amp; Payload</div>
                  <div className="kpi-value">{catalog.database.keys.toLocaleString()}</div>
                  <div className="kpi-meta mono">{formatBytes(catalog.database.bytes)}</div>
                </div>
                <div className="kpi-card">
                  <div className="kpi-label">Topology</div>
                  <div className="kpi-value">
                    {catalog.database.nodes} <span style={{ fontSize: 14, color: 'var(--text-muted)' }}>node(s)</span>
                  </div>
                  <div className="kpi-meta mono">
                    {catalog.database.partitions > 0
                      ? `${catalog.database.partitions} partitions`
                      : `${catalog.database.shards} shard(s)`}
                  </div>
                </div>
              </div>

              <div className="card">
                <div className="card-header">
                  <div className="card-title">
                    <Layers size={15} color="#f59e0b" />
                    All Namespaces in db0 ({catalog.namespaces.length})
                  </div>
                  <button
                    className="btn btn-sm"
                    onClick={() => onOpenQuery('SHOW NAMESPACES')}
                  >
                    <Sparkles size={13} /> Run SHOW NAMESPACES
                  </button>
                </div>
                <div className="table-wrap">
                  <table className="data-table">
                    <thead>
                      <tr>
                        <th>Namespace</th>
                        <th>Policy</th>
                        <th>Keys</th>
                        <th>Total Bytes</th>
                        <th>Avg Size</th>
                        <th>TTL Mix</th>
                        <th>Inferred JSON Fields</th>
                      </tr>
                    </thead>
                    <tbody>
                      {catalog.namespaces.map((ns) => (
                        <tr
                          key={ns.name}
                          style={{ cursor: 'pointer' }}
                          onClick={() => setSelectedNSName(ns.name)}
                        >
                          <td className="mono" style={{ fontWeight: 700, color: '#fbbf24' }}>{ns.name}</td>
                          <td>
                            {ns.configured ? (
                              <span className="badge emerald">{ns.durability} · {formatDurationMs(ns.default_ttl_ms)}</span>
                            ) : (
                              <span className="badge">unconfigured</span>
                            )}
                          </td>
                          <td className="mono">{ns.keys.toLocaleString()}</td>
                          <td className="mono">{formatBytes(ns.bytes)}</td>
                          <td className="mono">{ns.avg_bytes} B</td>
                          <td className="mono" style={{ fontSize: 12, color: 'var(--text-muted)' }}>
                            {ns.expiring_keys} exp / {ns.persistent_keys} perm
                          </td>
                          <td className="mono" style={{ fontSize: 12, color: '#c4b5fd' }}>
                            {ns.fields.length > 0
                              ? ns.fields.slice(0, 4).map((f) => f.path).join(', ') +
                                (ns.fields.length > 4 ? ` +${ns.fields.length - 4}` : '')
                              : '—'}
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            </>
          )}

          {/* Selected Namespace Detail */}
          {selectedNS && (
            <>
              <div className="card" style={{ display: 'flex', flexDirection: 'column', gap: 12 }}>
                <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', flexWrap: 'wrap', gap: 10 }}>
                  <div style={{ display: 'flex', alignItems: 'center', gap: 10, flexWrap: 'wrap' }}>
                    <FolderKanban size={18} color="#f59e0b" />
                    <h2 className="mono" style={{ margin: 0, fontSize: 18 }}>
                      {selectedNS.name === '(default)' ? '(default — no prefix)' : `${selectedNS.name}:*`}
                    </h2>
                    {selectedNS.configured ? (
                      <>
                        <span className="badge emerald">policy: {selectedNS.durability}</span>
                        <span className="badge sky">default ttl: {formatDurationMs(selectedNS.default_ttl_ms)}</span>
                      </>
                    ) : (
                      <span className="badge">dynamic prefix (no policy)</span>
                    )}
                  </div>

                  <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap' }}>
                    <button
                      className="btn btn-sm"
                      onClick={() =>
                        onOpenQuery(
                          selectedNS.name === '(default)'
                            ? `SELECT * FROM * WHERE namespace = '' LIMIT 100`
                            : `SELECT * FROM ${selectedNS.name} LIMIT 100`,
                        )
                      }
                    >
                      <BarChart3 size={13} /> Open in Query
                    </button>
                    <button
                      className="btn btn-primary btn-sm"
                      onClick={() => openCreateRecordForNS(selectedNS.name)}
                    >
                      <Plus size={13} /> Add Record
                    </button>
                  </div>
                </div>

                <div style={{ display: 'flex', gap: 18, flexWrap: 'wrap', fontSize: 12.5, color: 'var(--text-muted)' }}>
                  <span><strong className="mono" style={{ color: 'var(--text)' }}>{selectedNS.keys.toLocaleString()}</strong> keys</span>
                  <span><strong className="mono" style={{ color: 'var(--text)' }}>{formatBytes(selectedNS.bytes)}</strong> total</span>
                  <span><strong className="mono" style={{ color: 'var(--text)' }}>{selectedNS.avg_bytes} B</strong> avg</span>
                  <span>
                    <strong className="mono" style={{ color: 'var(--text)' }}>{selectedNS.expiring_keys}</strong> expiring /{' '}
                    <strong className="mono" style={{ color: 'var(--text)' }}>{selectedNS.persistent_keys}</strong> persistent
                  </span>
                  <span><strong className="mono" style={{ color: '#c4b5fd' }}>{selectedNS.fields.length}</strong> inferred JSON fields</span>
                </div>

                <div className="tabs">
                  <button
                    className={`tab-btn ${detailTab === 'schema' ? 'active' : ''}`}
                    onClick={() => setDetailTab('schema')}
                  >
                    Schema &amp; Fields ({selectedNS.fields.length + 4})
                  </button>
                  <button
                    className={`tab-btn ${detailTab === 'records' ? 'active' : ''}`}
                    onClick={() => setDetailTab('records')}
                  >
                    <Table2 size={12} style={{ marginRight: 4, verticalAlign: -1 }} />
                    Browse Records ({selectedNS.keys})
                  </button>
                  <button
                    className={`tab-btn ${detailTab === 'policy' ? 'active' : ''}`}
                    onClick={() => setDetailTab('policy')}
                  >
                    <Settings2 size={12} style={{ marginRight: 4, verticalAlign: -1 }} />
                    Policy &amp; Config
                  </button>
                </div>
              </div>

              {/* Sub-tab 1: Schema & Inferred JSON Fields */}
              {detailTab === 'schema' && (
                <div className="card">
                  <div className="card-header">
                    <div className="card-title">Inferred Schema for <span className="mono">{selectedNS.name}</span></div>
                    <button
                      className="btn btn-sm"
                      onClick={() => onOpenQuery(`DESCRIBE ${selectedNS.name}`)}
                    >
                      Run DESCRIBE
                    </button>
                  </div>
                  <div className="table-wrap">
                    <table className="data-table">
                      <thead>
                        <tr>
                          <th>Field</th>
                          <th>Type(s)</th>
                          <th>Presence</th>
                          <th>Distinct</th>
                          <th>Range / Samples</th>
                          <th>Explore</th>
                        </tr>
                      </thead>
                      <tbody>
                        <tr>
                          <td className="mono" style={{ color: '#7dd3fc' }}>key</td>
                          <td><span className="badge">builtin · string</span></td>
                          <td className="mono">100%</td>
                          <td className="mono">{selectedNS.keys}</td>
                          <td className="mono" style={{ fontSize: 12, color: 'var(--text-muted)' }}>Primary key</td>
                          <td>—</td>
                        </tr>
                        <tr>
                          <td className="mono" style={{ color: '#7dd3fc' }}>value</td>
                          <td>
                            <div style={{ display: 'flex', gap: 4, flexWrap: 'wrap' }}>
                              {(selectedNS.value_types ?? []).map((vt) => (
                                <span key={vt.label} className="badge">{vt.label} ({vt.count})</span>
                              ))}
                            </div>
                          </td>
                          <td className="mono">100%</td>
                          <td className="mono">—</td>
                          <td className="mono" style={{ fontSize: 12, color: 'var(--text-muted)' }}>Raw payload (avg {selectedNS.avg_bytes} B)</td>
                          <td>—</td>
                        </tr>
                        {selectedNS.fields.map((f) => (
                          <tr key={f.path}>
                            <td className="mono" style={{ fontWeight: 700, color: '#c4b5fd' }}>{f.path}</td>
                            <td>
                              <div style={{ display: 'flex', gap: 4, flexWrap: 'wrap' }}>
                                {f.types.map((t) => (
                                  <span key={t} className={`badge ${t === 'number' ? 'amber' : t === 'string' ? 'sky' : 'violet'}`}>
                                    {t}
                                  </span>
                                ))}
                              </div>
                            </td>
                            <td>
                              <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
                                <div style={{ width: 64, height: 6, background: 'var(--bg-input)', borderRadius: 999, overflow: 'hidden' }}>
                                  <div style={{ width: `${f.presence_pct}%`, height: '100%', background: '#10b981' }} />
                                </div>
                                <span className="mono" style={{ fontSize: 12 }}>{f.presence_pct}%</span>
                              </div>
                            </td>
                            <td className="mono">{f.distinct_count}</td>
                            <td className="mono" style={{ fontSize: 12, color: 'var(--text-muted)' }}>
                              {f.min_num !== undefined && f.max_num !== undefined
                                ? `[${f.min_num} .. ${f.max_num}] · `
                                : ''}
                              {(f.sample_values ?? []).join(', ')}
                            </td>
                            <td>
                              <button
                                className="btn btn-sm"
                                onClick={() =>
                                  onOpenQuery(
                                    selectedNS.name === '(default)'
                                      ? `SELECT ${f.path} AS val, COUNT(*) AS keys FROM * WHERE namespace = '' AND ${f.path} IS NOT NULL GROUP BY ${f.path} ORDER BY keys DESC`
                                      : `SELECT ${f.path} AS val, COUNT(*) AS keys FROM ${selectedNS.name} WHERE ${f.path} IS NOT NULL GROUP BY ${f.path} ORDER BY keys DESC`,
                                  )
                                }
                              >
                                <BarChart3 size={12} /> Chart
                              </button>
                            </td>
                          </tr>
                        ))}
                        {selectedNS.fields.length === 0 && (
                          <tr>
                            <td colSpan={6} style={{ color: 'var(--text-muted)', fontSize: 12.5, padding: 16 }}>
                              No JSON object fields detected in this namespace (values may be scalars, integers, or empty).
                            </td>
                          </tr>
                        )}
                      </tbody>
                    </table>
                  </div>
                </div>
              )}

              {/* Sub-tab 2: Browse & Edit Records */}
              {detailTab === 'records' && (
                <div className="card">
                  <div className="card-header" style={{ flexWrap: 'wrap' }}>
                    <div className="card-title">
                      Records in <span className="mono">{selectedNS.name}</span> ({filteredRecords.length})
                    </div>
                    <div style={{ display: 'flex', gap: 8, alignItems: 'center' }}>
                      <div style={{ position: 'relative' }}>
                        <Search
                          size={12}
                          style={{ position: 'absolute', left: 8, top: '50%', transform: 'translateY(-50%)', color: 'var(--text-dim)' }}
                        />
                        <input
                          className="input mono"
                          style={{ padding: '5px 8px 5px 25px', fontSize: 12, width: 200 }}
                          placeholder="Filter records..."
                          value={recordSearch}
                          onChange={(e) => setRecordSearch(e.target.value)}
                        />
                      </div>
                      <button
                        className="btn btn-sm"
                        disabled={recordsLoading}
                        onClick={() => loadRecords(selectedNS, true)}
                      >
                        <RefreshCw size={12} /> Refresh
                      </button>
                    </div>
                  </div>

                  <div className="table-wrap" style={{ maxHeight: 440, overflowY: 'auto' }}>
                    <table className="data-table">
                      <thead>
                        <tr>
                          {(recordsRes?.columns ?? [])
                            .filter((c) => c.name !== 'value')
                            .map((col) => (
                              <th key={col.name}>{col.name}</th>
                            ))}
                          <th>Actions</th>
                        </tr>
                      </thead>
                      <tbody>
                        {filteredRecords.map((row, rIdx) => {
                          const cols = recordsRes?.columns ?? []
                          const keyIdx = cols.findIndex((c) => c.name === 'key')
                          const valIdx = cols.findIndex((c) => c.name === 'value')
                          const keyStr = keyIdx >= 0 ? String(row[keyIdx] ?? '') : ''
                          const valStr = valIdx >= 0 ? String(row[valIdx] ?? '') : ''
                          return (
                            <tr key={keyStr || rIdx}>
                              {cols.map((col, cIdx) => {
                                if (col.name === 'value') return null
                                const cell = row[cIdx]
                                const txt = cell === null || cell === undefined ? '—' : String(cell)
                                return (
                                  <td
                                    key={col.name}
                                    className="mono"
                                    style={{
                                      color:
                                        col.name === 'key'
                                          ? '#7dd3fc'
                                          : col.type === 'number'
                                            ? '#fbbf24'
                                            : '#cbd5e1',
                                    }}
                                  >
                                    {txt.length > 42 ? txt.slice(0, 39) + '…' : txt}
                                  </td>
                                )
                              })}
                              <td>
                                <div style={{ display: 'flex', gap: 4 }}>
                                  <button
                                    className="btn btn-sm"
                                    title="Edit value / TTL"
                                    onClick={() => {
                                      let pretty = valStr
                                      try {
                                        pretty = JSON.stringify(JSON.parse(valStr), null, 2)
                                      } catch {
                                        // keep raw
                                      }
                                      setRecordModal({
                                        mode: 'edit',
                                        key: keyStr,
                                        value: pretty,
                                        ttlSec: '',
                                        keepTTL: true,
                                      })
                                    }}
                                  >
                                    <Edit3 size={12} />
                                  </button>
                                  <button
                                    className="btn btn-sm"
                                    title="Touch TTL"
                                    onClick={() => setTtlModal({ key: keyStr, ttlSec: '3600' })}
                                  >
                                    <Clock size={12} />
                                  </button>
                                  <button
                                    className="btn btn-sm btn-danger"
                                    title="Delete key"
                                    onClick={() => handleDeleteKey(keyStr)}
                                  >
                                    <Trash2 size={12} />
                                  </button>
                                </div>
                              </td>
                            </tr>
                          )
                        })}
                        {filteredRecords.length === 0 && (
                          <tr>
                            <td colSpan={8} style={{ textAlign: 'center', color: 'var(--text-muted)', padding: 24 }}>
                              {recordsLoading ? 'Loading records...' : 'No records in this namespace.'}
                            </td>
                          </tr>
                        )}
                      </tbody>
                    </table>
                  </div>
                </div>
              )}

              {/* Sub-tab 3: Policy & Config */}
              {detailTab === 'policy' && (
                <div className="card" style={{ display: 'flex', flexDirection: 'column', gap: 14 }}>
                  <div className="card-header" style={{ marginBottom: 0 }}>
                    <div className="card-title">Namespace Policy Configuration</div>
                    {clusterEnabled && selectedNS.name !== '(default)' && (
                      <button
                        className="btn btn-primary btn-sm"
                        onClick={() =>
                          setPolicyModal({
                            name: selectedNS.name,
                            durability: selectedNS.durability || 'durable',
                            flushMs: selectedNS.flush_interval_ms || 0,
                            defaultTTLMs: selectedNS.default_ttl_ms || 0,
                          })
                        }
                      >
                        <Settings2 size={13} /> Edit via G0.CONFIGURE_NS
                      </button>
                    )}
                  </div>

                  {selectedNS.configured ? (
                    <div className="kpi-grid" style={{ gridTemplateColumns: 'repeat(3, minmax(0, 1fr))' }}>
                      <div>
                        <div className="kpi-label">Durability Tier</div>
                        <div className="mono" style={{ fontSize: 18, fontWeight: 700, color: '#34d399' }}>
                          {selectedNS.durability}
                        </div>
                      </div>
                      <div>
                        <div className="kpi-label">Flush Interval</div>
                        <div className="mono" style={{ fontSize: 18, fontWeight: 700 }}>
                          {selectedNS.flush_interval_ms} ms
                        </div>
                      </div>
                      <div>
                        <div className="kpi-label">Default TTL</div>
                        <div className="mono" style={{ fontSize: 18, fontWeight: 700 }}>
                          {formatDurationMs(selectedNS.default_ttl_ms)}
                        </div>
                      </div>
                    </div>
                  ) : (
                    <p style={{ margin: 0, fontSize: 13, color: 'var(--text-muted)' }}>
                      This namespace currently uses the server default durability and has no explicit policy.
                      {clusterEnabled
                        ? ' Click "Edit via G0.CONFIGURE_NS" above to register a cluster-wide policy.'
                        : ' Add a TOML block to your --config file to assign a per-namespace policy:'}
                    </p>
                  )}

                  {selectedNS.name !== '(default)' && (
                    <pre
                      className="mono"
                      style={{
                        margin: 0,
                        background: '#070a10',
                        border: '1px solid var(--border)',
                        borderRadius: 8,
                        padding: 12,
                        fontSize: 12,
                        color: '#93c5fd',
                      }}
                    >{`[namespace.${selectedNS.name}]
durability = "${selectedNS.durability || 'periodic'}"
flush_interval_ms = ${selectedNS.flush_interval_ms || 10}
default_ttl = "${selectedNS.default_ttl_ms ? formatDurationMs(selectedNS.default_ttl_ms) : '24h'}"`}</pre>
                  )}
                </div>
              )}
            </>
          )}
        </div>
      </div>

      {/* Create / Edit Record Modal */}
      {recordModal && (
        <div className="modal-backdrop" onClick={() => !busy && setRecordModal(null)}>
          <div className="modal-card" style={{ maxWidth: 560 }} onClick={(e) => e.stopPropagation()}>
            <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between' }}>
              <h3 style={{ margin: 0 }}>
                {recordModal.mode === 'create' ? 'New Record (SET)' : `Edit Record`}
              </h3>
              <button className="btn btn-sm" onClick={() => setRecordModal(null)}><X size={14} /></button>
            </div>
            <div className="field">
              <label>Key</label>
              <input
                className="input mono"
                disabled={recordModal.mode === 'edit'}
                placeholder="profiles:106"
                value={recordModal.key}
                onChange={(e) => setRecordModal({ ...recordModal, key: e.target.value })}
              />
            </div>
            <div className="field">
              <label>Value (JSON, string, or integer)</label>
              <textarea
                className="input mono"
                rows={7}
                value={recordModal.value}
                onChange={(e) => setRecordModal({ ...recordModal, value: e.target.value })}
              />
            </div>
            <div className="form-grid">
              <div className="field">
                <label>TTL (seconds, optional)</label>
                <input
                  className="input mono"
                  type="number"
                  min={1}
                  disabled={recordModal.keepTTL}
                  placeholder="3600 (blank = persistent / ns default)"
                  value={recordModal.ttlSec}
                  onChange={(e) => setRecordModal({ ...recordModal, ttlSec: e.target.value })}
                />
              </div>
              {recordModal.mode === 'edit' && (
                <label style={{ display: 'flex', alignItems: 'center', gap: 8, marginTop: 18, fontSize: 12.5 }}>
                  <input
                    type="checkbox"
                    checked={recordModal.keepTTL}
                    onChange={(e) => setRecordModal({ ...recordModal, keepTTL: e.target.checked })}
                  />
                  Preserve existing TTL (KEEPTTL)
                </label>
              )}
            </div>
            <div style={{ display: 'flex', justifyContent: 'flex-end', gap: 8 }}>
              <button className="btn" disabled={busy} onClick={() => setRecordModal(null)}>Cancel</button>
              <button
                className="btn btn-primary"
                disabled={busy || !recordModal.key.trim()}
                onClick={handleSaveRecord}
              >
                {busy ? 'Saving...' : 'Save Record'}
              </button>
            </div>
          </div>
        </div>
      )}

      {/* Touch TTL Modal */}
      {ttlModal && (
        <div className="modal-backdrop" onClick={() => !busy && setTtlModal(null)}>
          <div className="modal-card" style={{ maxWidth: 420 }} onClick={(e) => e.stopPropagation()}>
            <h3 style={{ margin: 0 }}>Refresh TTL (TOUCHTTL)</h3>
            <p style={{ margin: 0, fontSize: 12.5, color: 'var(--text-muted)' }}>
              Key: <span className="mono">{ttlModal.key}</span>
            </p>
            <div className="field">
              <label>New TTL (seconds)</label>
              <input
                className="input mono"
                type="number"
                min={1}
                value={ttlModal.ttlSec}
                onChange={(e) => setTtlModal({ ...ttlModal, ttlSec: e.target.value })}
              />
            </div>
            <div style={{ display: 'flex', justifyContent: 'flex-end', gap: 8 }}>
              <button className="btn" disabled={busy} onClick={() => setTtlModal(null)}>Cancel</button>
              <button className="btn btn-primary" disabled={busy} onClick={handleTouchTTL}>Update TTL</button>
            </div>
          </div>
        </div>
      )}

      {/* Configure Namespace Policy Modal */}
      {policyModal && (
        <div className="modal-backdrop" onClick={() => !busy && setPolicyModal(null)}>
          <div className="modal-card" onClick={(e) => e.stopPropagation()}>
            <h3 style={{ margin: 0 }}>Configure Namespace Policy (G0.CONFIGURE_NS)</h3>
            <div className="form-grid">
              <div className="field">
                <label>Namespace Name</label>
                <input
                  className="input mono"
                  placeholder="profiles"
                  value={policyModal.name}
                  onChange={(e) => setPolicyModal({ ...policyModal, name: e.target.value })}
                />
              </div>
              <div className="field">
                <label>Durability Tier</label>
                <select
                  className="select"
                  value={policyModal.durability}
                  onChange={(e) => setPolicyModal({ ...policyModal, durability: e.target.value })}
                >
                  <option value="durable">durable (strong fsync)</option>
                  <option value="periodic">periodic (batched flush)</option>
                  <option value="async">async (low-latency AP)</option>
                </select>
              </div>
              <div className="field">
                <label>Flush Interval (ms)</label>
                <input
                  className="input mono"
                  type="number"
                  min={0}
                  value={policyModal.flushMs}
                  onChange={(e) => setPolicyModal({ ...policyModal, flushMs: Number(e.target.value) })}
                />
              </div>
              <div className="field">
                <label>Default TTL (ms, 0 = none)</label>
                <input
                  className="input mono"
                  type="number"
                  min={0}
                  value={policyModal.defaultTTLMs}
                  onChange={(e) => setPolicyModal({ ...policyModal, defaultTTLMs: Number(e.target.value) })}
                />
              </div>
            </div>
            <div style={{ display: 'flex', justifyContent: 'flex-end', gap: 8 }}>
              <button className="btn" disabled={busy} onClick={() => setPolicyModal(null)}>Cancel</button>
              <button
                className="btn btn-primary"
                disabled={busy || !policyModal.name.trim()}
                onClick={handleSavePolicy}
              >
                {busy ? 'Applying...' : 'Apply Policy'}
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  )
}
