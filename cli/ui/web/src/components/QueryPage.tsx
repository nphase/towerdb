import React, { useCallback, useEffect, useMemo, useState } from 'react'
import {
  BarChart3,
  Copy,
  Database,
  Download,
  Filter,
  Play,
  RefreshCw,
  Search,
  Sparkles,
  Table2,
  X,
} from 'lucide-react'
import { api } from '../api'
import type { DatasetProfile, QueryResult } from '../types'
import { DistributionBarCard, ResultVisualizer, type ChartKind } from './QueryCharts'

interface QueryPageProps {
  endpoint: string
  initialSQL?: string | null
  onInitialSQLConsumed?: () => void
}

type ViewMode = 'split' | 'chart' | 'table' | 'overview'

const BUILTIN_COLS = ['key', 'namespace', 'value_type', 'value', 'bytes', 'ttl_sec', 'slot', 'partition', 'node']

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

function escapeSQL(s: string): string {
  return s.replace(/'/g, "''")
}

export const QueryPage: React.FC<QueryPageProps> = ({
  endpoint,
  initialSQL,
  onInitialSQLConsumed,
}) => {
  const [sql, setSql] = useState(
    'SELECT namespace, COUNT(*) AS keys, SUM(bytes) AS total_bytes, AVG(bytes) AS avg_bytes, P95(bytes) AS p95_bytes FROM * GROUP BY namespace ORDER BY keys DESC',
  )
  const [result, setResult] = useState<QueryResult | null>(null)
  const [profile, setProfile] = useState<DatasetProfile | null>(null)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)

  // Visual filter bar state
  const [fNamespace, setFNamespace] = useState<string>('')
  const [fValueType, setFValueType] = useState<string>('')
  const [fTTL, setFTTL] = useState<'all' | 'expiring' | 'persistent'>('all')
  const [fKeyPattern, setFKeyPattern] = useState<string>('')

  // View & Chart controls
  const [viewMode, setViewMode] = useState<ViewMode>('split')
  const [chartType, setChartType] = useState<ChartKind>('bar')
  const [xField, setXField] = useState<string>('')
  const [yField, setYField] = useState<string>('')

  // Table sort & row inspector
  const [sortCol, setSortCol] = useState<number | null>(null)
  const [sortDesc, setSortDesc] = useState(false)
  const [rowFilter, setRowFilter] = useState('')
  const [selectedRow, setSelectedRow] = useState<Record<string, unknown> | null>(null)
  const [copiedMsg, setCopiedMsg] = useState<string | null>(null)

  const runQuery = useCallback(
    async (queryText: string, refresh = false) => {
      setLoading(true)
      setError(null)
      try {
        const res = await api.query({
          sql: queryText,
          refresh,
          include_profile: true,
        })
        setResult(res)
        if (res.profile) {
          setProfile(res.profile)
        }
        setSortCol(null)
        const sug = res.suggested_chart
        if (sug && sug.type !== 'table') {
          setChartType(sug.type)
          if (sug.x_field) setXField(sug.x_field)
          if (sug.y_field) setYField(sug.y_field)
        } else if (res.columns && res.columns.length > 0) {
          setXField(res.columns[0].name)
          const numCol = res.columns.find((c) => c.type === 'number')
          setYField(numCol ? numCol.name : res.columns[Math.min(1, res.columns.length - 1)].name)
        }
      } catch (err) {
        setError(err instanceof Error ? err.message : String(err))
      } finally {
        setLoading(false)
      }
    },
    [],
  )

  useEffect(() => {
    if (initialSQL) {
      setSql(initialSQL)
      runQuery(initialSQL, false)
      onInitialSQLConsumed?.()
    }
  }, [initialSQL, onInitialSQLConsumed, runQuery])

  useEffect(() => {
    if (!initialSQL) {
      runQuery(sql, false)
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [endpoint])

  const applyVisualFilters = (
    nextNS = fNamespace,
    nextType = fValueType,
    nextTTL = fTTL,
    nextKey = fKeyPattern,
  ) => {
    const conds: string[] = []
    if (nextNS && nextNS !== '(default)') {
      conds.push(`namespace = '${escapeSQL(nextNS)}'`)
    } else if (nextNS === '(default)') {
      conds.push(`namespace = ''`)
    }
    if (nextType) {
      conds.push(`value_type = '${escapeSQL(nextType)}'`)
    }
    if (nextTTL === 'expiring') {
      conds.push('ttl_ms >= 0')
    } else if (nextTTL === 'persistent') {
      conds.push('ttl_ms = -1')
    }
    if (nextKey.trim()) {
      const pat = nextKey.includes('%') ? nextKey.trim() : `%${nextKey.trim()}%`
      conds.push(`key LIKE '${escapeSQL(pat)}'`)
    }
    const where = conds.length > 0 ? ` WHERE ${conds.join(' AND ')}` : ''
    const generated = `SELECT key, namespace, value_type, bytes, ttl_sec, slot, node, value FROM *${where} ORDER BY bytes DESC LIMIT 200`
    setSql(generated)
    runQuery(generated, false)
  }

  const presets = useMemo(() => {
    const list = [
      {
        label: 'SHOW NAMESPACES (Catalog)',
        sql: 'SHOW NAMESPACES',
      },
      {
        label: 'SHOW DATABASES',
        sql: 'SHOW DATABASES',
      },
      {
        label: 'SHOW PARTITIONS',
        sql: 'SHOW PARTITIONS',
      },
      {
        label: 'Keys & Bytes by Namespace',
        sql: 'SELECT namespace, COUNT(*) AS keys, SUM(bytes) AS total_bytes, AVG(bytes) AS avg_bytes, P95(bytes) AS p95_bytes FROM * GROUP BY namespace ORDER BY keys DESC',
      },
      {
        label: 'All Live Records',
        sql: 'SELECT key, namespace, value_type, bytes, ttl_sec, slot, node, value FROM * ORDER BY key ASC LIMIT 200',
      },
      {
        label: 'Keys per Cluster Node & Partition',
        sql: 'SELECT node, partition, COUNT(*) AS keys, SUM(bytes) AS bytes FROM * GROUP BY node, partition ORDER BY node ASC, partition ASC',
      },
      {
        label: 'Soonest Expiring Keys',
        sql: 'SELECT key, namespace, ttl_sec, bytes, value FROM * WHERE ttl_ms >= 0 ORDER BY ttl_ms ASC LIMIT 100',
      },
      {
        label: 'Largest Values',
        sql: 'SELECT key, namespace, value_type, bytes, ttl_sec, value FROM * ORDER BY bytes DESC LIMIT 100',
      },
      {
        label: 'Breakdown by Value Type',
        sql: 'SELECT value_type, COUNT(*) AS keys, SUM(bytes) AS total_bytes, MAX(bytes) AS max_bytes FROM * GROUP BY value_type ORDER BY keys DESC',
      },
    ]
    if (profile?.json_paths && profile.json_paths.length > 0) {
      const p0 = profile.json_paths[0]
      list.unshift({
        label: `Group by JSON ${p0}`,
        sql: `SELECT ${p0} AS field_val, COUNT(*) AS keys, AVG(bytes) AS avg_bytes FROM * WHERE ${p0} IS NOT NULL GROUP BY ${p0} ORDER BY keys DESC`,
      })
    }
    return list
  }, [profile?.json_paths])

  const displayedRows = useMemo(() => {
    const rawRows = result?.rows ?? []
    const q = rowFilter.trim().toLowerCase()
    let filtered = rawRows
    if (q) {
      filtered = rawRows.filter((row) =>
        row.some((cell) => cell !== null && cell !== undefined && String(cell).toLowerCase().includes(q)),
      )
    }
    if (sortCol === null) return filtered
    return [...filtered].sort((a, b) => {
      const va = a[sortCol]
      const vb = b[sortCol]
      if (va === vb) return 0
      if (va === null || va === undefined) return 1
      if (vb === null || vb === undefined) return -1
      const na = Number(va)
      const nb = Number(vb)
      let cmp = 0
      if (Number.isFinite(na) && Number.isFinite(nb) && va !== '' && vb !== '') {
        cmp = na - nb
      } else {
        cmp = String(va).localeCompare(String(vb))
      }
      return sortDesc ? -cmp : cmp
    })
  }, [result?.rows, rowFilter, sortCol, sortDesc])

  const handleExport = async (format: 'csv' | 'json') => {
    try {
      const { blob, filename } = await api.exportQuery(sql, format)
      const url = URL.createObjectURL(blob)
      const a = document.createElement('a')
      a.href = url
      a.download = filename
      document.body.appendChild(a)
      a.click()
      a.remove()
      URL.revokeObjectURL(url)
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err))
    }
  }

  const copyText = (label: string, text: string) => {
    navigator.clipboard.writeText(text)
    setCopiedMsg(label)
    setTimeout(() => setCopiedMsg(null), 1500)
  }

  const namespaces = profile?.namespaces ?? []
  const valueTypes = profile?.value_types ?? []
  const jsonPaths = profile?.json_paths ?? []

  return (
    <div className="page-stack">
      <div className="section-header">
        <div>
          <h1 className="section-title">Query &amp; Visualize</h1>
          <p className="section-sub">
            Run SQL-like <span className="mono">TowerQL</span> queries with JSON path extraction (<span className="mono">$.field</span>), aggregations, and interactive charts across live records
          </p>
        </div>
        <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap', alignItems: 'center' }}>
          <div className="tabs">
            <button className={`tab-btn ${viewMode === 'split' ? 'active' : ''}`} onClick={() => setViewMode('split')}>
              Split
            </button>
            <button className={`tab-btn ${viewMode === 'chart' ? 'active' : ''}`} onClick={() => setViewMode('chart')}>
              <BarChart3 size={12} style={{ marginRight: 4, verticalAlign: -1 }} />
              Chart
            </button>
            <button className={`tab-btn ${viewMode === 'table' ? 'active' : ''}`} onClick={() => setViewMode('table')}>
              <Table2 size={12} style={{ marginRight: 4, verticalAlign: -1 }} />
              Table
            </button>
            <button className={`tab-btn ${viewMode === 'overview' ? 'active' : ''}`} onClick={() => setViewMode('overview')}>
              <Database size={12} style={{ marginRight: 4, verticalAlign: -1 }} />
              Dataset Overview
            </button>
          </div>
          <button className="btn btn-sm" onClick={() => handleExport('csv')} disabled={!result || result.returned_rows === 0}>
            <Download size={13} /> CSV
          </button>
          <button className="btn btn-sm" onClick={() => handleExport('json')} disabled={!result || result.returned_rows === 0}>
            <Download size={13} /> JSON
          </button>
        </div>
      </div>

      {/* No-Code Visual Filter Bar */}
      <div className="card" style={{ padding: '12px 14px', display: 'flex', flexDirection: 'column', gap: 10 }}>
        <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', flexWrap: 'wrap', gap: 8 }}>
          <div style={{ display: 'flex', alignItems: 'center', gap: 8, fontSize: 12.5, fontWeight: 600 }}>
            <Filter size={14} color="#f59e0b" />
            <span>Visual Filter Bar</span>
            {profile && (
              <span className="badge mono">
                {profile.total_keys.toLocaleString()} live keys · {formatBytes(profile.total_bytes)} ·{' '}
                {(profile.nodes_queried ?? []).length} node(s)
              </span>
            )}
          </div>
          {(fNamespace || fValueType || fTTL !== 'all' || fKeyPattern) && (
            <button
              className="btn btn-sm"
              onClick={() => {
                setFNamespace('')
                setFValueType('')
                setFTTL('all')
                setFKeyPattern('')
                applyVisualFilters('', '', 'all', '')
              }}
            >
              Reset Filters
            </button>
          )}
        </div>

        <div style={{ display: 'flex', flexWrap: 'wrap', gap: 10, alignItems: 'center' }}>
          {/* Namespace quick filter chips */}
          <div className="chip-row" style={{ alignItems: 'center' }}>
            <span style={{ fontSize: 11.5, color: 'var(--text-dim)', marginRight: 2 }}>NS:</span>
            <button
              className="chip"
              style={fNamespace === '' ? { borderColor: 'var(--accent)', color: '#fbbf24' } : undefined}
              onClick={() => {
                setFNamespace('')
                applyVisualFilters('', fValueType, fTTL, fKeyPattern)
              }}
            >
              All
            </button>
            {namespaces.slice(0, 6).map((ns) => (
              <button
                key={ns.label}
                className="chip"
                style={fNamespace === ns.label ? { borderColor: 'var(--accent)', color: '#fbbf24' } : undefined}
                onClick={() => {
                  setFNamespace(ns.label)
                  applyVisualFilters(ns.label, fValueType, fTTL, fKeyPattern)
                }}
              >
                {ns.label} ({ns.count})
              </button>
            ))}
          </div>

          <select
            className="select"
            style={{ padding: '4px 8px', fontSize: 12 }}
            value={fValueType}
            onChange={(e) => {
              setFValueType(e.target.value)
              applyVisualFilters(fNamespace, e.target.value, fTTL, fKeyPattern)
            }}
          >
            <option value="">Type: All</option>
            {valueTypes.map((vt) => (
              <option key={vt.label} value={vt.label}>
                Type: {vt.label} ({vt.count})
              </option>
            ))}
          </select>

          <select
            className="select"
            style={{ padding: '4px 8px', fontSize: 12 }}
            value={fTTL}
            onChange={(e) => {
              const v = e.target.value as 'all' | 'expiring' | 'persistent'
              setFTTL(v)
              applyVisualFilters(fNamespace, fValueType, v, fKeyPattern)
            }}
          >
            <option value="all">TTL: All</option>
            <option value="expiring">TTL: Expiring</option>
            <option value="persistent">TTL: Persistent</option>
          </select>

          <div style={{ display: 'flex', gap: 6, flex: 1, minWidth: 180 }}>
            <input
              className="input mono"
              style={{ flex: 1, padding: '4px 9px', fontSize: 12 }}
              placeholder="Key contains or LIKE pattern (e.g. profiles:%)..."
              value={fKeyPattern}
              onChange={(e) => setFKeyPattern(e.target.value)}
              onKeyDown={(e) => e.key === 'Enter' && applyVisualFilters()}
            />
            <button className="btn btn-sm" onClick={() => applyVisualFilters()}>
              Apply
            </button>
          </div>
        </div>
      </div>

      {/* TowerQL Editor */}
      <div className="card" style={{ display: 'flex', flexDirection: 'column', gap: 10 }}>
        <div className="card-header" style={{ marginBottom: 0, flexWrap: 'wrap' }}>
          <div style={{ display: 'flex', alignItems: 'center', gap: 8, flexWrap: 'wrap' }}>
            <Sparkles size={15} color="#f59e0b" />
            <span className="card-title">TowerQL Editor</span>
            <select
              className="select"
              style={{ padding: '4px 8px', fontSize: 12 }}
              value=""
              onChange={(e) => {
                if (!e.target.value) return
                setSql(e.target.value)
                runQuery(e.target.value, false)
              }}
            >
              <option value="">Load preset query...</option>
              {presets.map((p) => (
                <option key={p.label} value={p.sql}>
                  {p.label}
                </option>
              ))}
            </select>
          </div>

          <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
            <button
              className="btn btn-sm"
              disabled={loading}
              onClick={() => runQuery(sql, true)}
              title="Re-scan live records from TowerDB bypassing the 5s snapshot cache"
            >
              <RefreshCw size={13} />
              Refresh Snapshot
            </button>
            <button className="btn btn-primary btn-sm" disabled={loading} onClick={() => runQuery(sql, false)}>
              <Play size={13} />
              {loading ? 'Running...' : 'Run Query (⌘↵)'}
            </button>
          </div>
        </div>

        <textarea
          className="input mono"
          rows={3}
          style={{ width: '100%', resize: 'vertical', lineHeight: 1.5, fontSize: 13 }}
          value={sql}
          onChange={(e) => setSql(e.target.value)}
          onKeyDown={(e) => {
            if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') {
              e.preventDefault()
              runQuery(sql, false)
            }
          }}
        />

        {/* Clickable schema & discovered JSON field chips */}
        <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', flexWrap: 'wrap', gap: 8 }}>
          <div className="chip-row" style={{ alignItems: 'center' }}>
            <span style={{ fontSize: 11, color: 'var(--text-dim)' }}>Fields:</span>
            {BUILTIN_COLS.map((c) => (
              <button key={c} className="chip" onClick={() => setSql((s) => `${s} ${c}`)}>
                {c}
              </button>
            ))}
            {jsonPaths.slice(0, 8).map((jp) => (
              <button
                key={jp}
                className="chip"
                style={{ borderColor: 'rgba(167, 139, 250, 0.45)', color: '#c4b5fd' }}
                onClick={() => setSql((s) => `${s} ${jp}`)}
              >
                {jp}
              </button>
            ))}
          </div>

          {result && (
            <div className="mono" style={{ fontSize: 11.5, color: 'var(--text-muted)' }}>
              {result.returned_rows.toLocaleString()} rows ({result.total_matched.toLocaleString()} matched /{' '}
              {result.total_scanned.toLocaleString()} scanned) · {result.elapsed_ms.toFixed(2)}ms query ·{' '}
              {result.cached ? 'cached snapshot' : `${result.scan_ms.toFixed(1)}ms scan`}
            </div>
          )}
        </div>
      </div>

      {error && (
        <div className="alert error">
          <span className="mono">{error}</span>
          <button className="btn btn-sm" onClick={() => setError(null)}>Dismiss</button>
        </div>
      )}

      {/* Dataset Overview View */}
      {viewMode === 'overview' && profile && (
        <div className="charts-grid">
          <DistributionBarCard
            title="Keys by Namespace"
            subtitle="Click a namespace to filter records"
            buckets={profile.namespaces}
            onSelectBucket={(ns) => {
              setFNamespace(ns)
              setViewMode('split')
              applyVisualFilters(ns, fValueType, fTTL, fKeyPattern)
            }}
          />
          <DistributionBarCard
            title="Value Types"
            subtitle="Auto-detected payload classification"
            buckets={profile.value_types}
            onSelectBucket={(vt) => {
              setFValueType(vt)
              setViewMode('split')
              applyVisualFilters(fNamespace, vt, fTTL, fKeyPattern)
            }}
          />
          <DistributionBarCard
            title="TTL Remaining Distribution"
            subtitle={`Expiring: ${profile.expiring_keys} · Persistent: ${profile.persistent_keys}`}
            buckets={profile.ttl_buckets}
          />
          <DistributionBarCard
            title="Value Size Distribution"
            subtitle={`Total live payload: ${formatBytes(profile.total_bytes)}`}
            buckets={profile.size_buckets}
          />
        </div>
      )}

      {/* Interactive Chart Panel */}
      {(viewMode === 'split' || viewMode === 'chart') && result && (
        <ResultVisualizer
          result={result}
          chartType={chartType}
          xField={xField}
          yField={yField}
          onChartTypeChange={setChartType}
          onXFieldChange={setXField}
          onYFieldChange={setYField}
        />
      )}

      {/* Results Table */}
      {(viewMode === 'split' || viewMode === 'table') && result && (
        <div className="card">
          <div className="card-header" style={{ flexWrap: 'wrap' }}>
            <div className="card-title">
              <Table2 size={15} color="#38bdf8" />
              Query Results ({displayedRows.length.toLocaleString()} rows)
            </div>
            <div style={{ position: 'relative' }}>
              <Search
                size={13}
                style={{ position: 'absolute', left: 9, top: '50%', transform: 'translateY(-50%)', color: 'var(--text-dim)' }}
              />
              <input
                className="input"
                style={{ paddingLeft: 28, width: 220 }}
                placeholder="Search in results..."
                value={rowFilter}
                onChange={(e) => setRowFilter(e.target.value)}
              />
            </div>
          </div>

          <div className="table-wrap" style={{ maxHeight: 420, overflowY: 'auto' }}>
            <table className="data-table">
              <thead>
                <tr>
                  {(result.columns ?? []).map((col, idx) => (
                    <th
                      key={col.name}
                      style={{ cursor: 'pointer', userSelect: 'none' }}
                      onClick={() => {
                        if (sortCol === idx) {
                          setSortDesc((d) => !d)
                        } else {
                          setSortCol(idx)
                          setSortDesc(false)
                        }
                      }}
                    >
                      {col.name}{' '}
                      {sortCol === idx ? (sortDesc ? '▼' : '▲') : ''}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {displayedRows.map((row, rIdx) => (
                  <tr
                    key={rIdx}
                    style={{ cursor: 'pointer' }}
                    onClick={() => {
                      const obj: Record<string, unknown> = {}
                      ;(result.columns ?? []).forEach((col, cIdx) => {
                        obj[col.name] = row[cIdx]
                      })
                      setSelectedRow(obj)
                    }}
                  >
                    {(result.columns ?? []).map((col, cIdx) => {
                      const cell = row[cIdx]
                      const text =
                        cell === null || cell === undefined
                          ? 'NULL'
                          : typeof cell === 'object'
                            ? JSON.stringify(cell)
                            : String(cell)
                      const clipped = text.length > 90 ? text.slice(0, 87) + '…' : text
                      return (
                        <td
                          key={col.name}
                          className="mono"
                          style={{
                            color:
                              cell === null || cell === undefined
                                ? 'var(--text-dim)'
                                : col.type === 'number'
                                  ? '#fbbf24'
                                  : col.name === 'key'
                                    ? '#7dd3fc'
                                    : '#cbd5e1',
                          }}
                        >
                          {clipped}
                        </td>
                      )
                    })}
                  </tr>
                ))}
                {displayedRows.length === 0 && (
                  <tr>
                    <td
                      colSpan={Math.max(1, (result.columns ?? []).length)}
                      style={{ textAlign: 'center', color: 'var(--text-muted)', padding: 24 }}
                    >
                      No rows matched this query.
                    </td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {/* Row Inspector Modal */}
      {selectedRow && (
        <div className="modal-backdrop" onClick={() => setSelectedRow(null)}>
          <div className="modal-card" style={{ maxWidth: 640 }} onClick={(e) => e.stopPropagation()}>
            <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between' }}>
              <h3 style={{ margin: 0, fontSize: 15 }}>Row Inspector</h3>
              <button className="btn btn-sm" onClick={() => setSelectedRow(null)}>
                <X size={14} />
              </button>
            </div>

            <div style={{ display: 'flex', flexDirection: 'column', gap: 10, maxHeight: '65vh', overflowY: 'auto' }}>
              {Object.entries(selectedRow).map(([k, v]) => {
                let pretty = v === null || v === undefined ? 'NULL' : String(v)
                if (typeof v === 'string') {
                  const t = v.trim()
                  if ((t.startsWith('{') && t.endsWith('}')) || (t.startsWith('[') && t.endsWith(']'))) {
                    try {
                      pretty = JSON.stringify(JSON.parse(t), null, 2)
                    } catch {
                      // keep raw string
                    }
                  }
                } else if (typeof v === 'object' && v !== null) {
                  pretty = JSON.stringify(v, null, 2)
                }
                return (
                  <div key={k} style={{ display: 'flex', flexDirection: 'column', gap: 4 }}>
                    <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between' }}>
                      <span className="mono" style={{ fontSize: 11.5, color: 'var(--text-muted)', fontWeight: 600 }}>
                        {k}
                      </span>
                      <button className="btn btn-sm" onClick={() => copyText(k, pretty)}>
                        <Copy size={11} /> {copiedMsg === k ? 'Copied' : 'Copy'}
                      </button>
                    </div>
                    <pre
                      className="mono"
                      style={{
                        margin: 0,
                        background: '#070a10',
                        border: '1px solid var(--border)',
                        borderRadius: 7,
                        padding: '8px 10px',
                        fontSize: 12,
                        whiteSpace: 'pre-wrap',
                        wordBreak: 'break-word',
                        color: '#e2e8f0',
                      }}
                    >
                      {pretty}
                    </pre>
                  </div>
                )
              })}
            </div>
          </div>
        </div>
      )}
    </div>
  )
}
