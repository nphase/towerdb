import React, { useCallback, useEffect, useRef, useState } from 'react'
import {
  Activity,
  BarChart3,
  Database,
  Network,
  Pause,
  Play,
  Plug,
  Shield,
  Terminal,
} from 'lucide-react'
import { api } from './api'
import { CatalogPage } from './components/CatalogPage'
import { ClusterPage } from './components/ClusterPage'
import { ConsolePage } from './components/ConsolePage'
import { MaintenancePage } from './components/MaintenancePage'
import { OverviewPage } from './components/OverviewPage'
import { QueryPage } from './components/QueryPage'
import type { PublicProfile, SnapshotPayload, TelemetryPoint } from './types'

type Page = 'overview' | 'cluster' | 'catalog' | 'query' | 'console' | 'maintenance'

const MAX_HISTORY = 60

export const App: React.FC = () => {
  const [page, setPage] = useState<Page>('overview')
  const [pendingQuerySQL, setPendingQuerySQL] = useState<string | null>(null)
  const [snapshot, setSnapshot] = useState<SnapshotPayload | null>(null)
  const [history, setHistory] = useState<TelemetryPoint[]>([])
  const [profiles, setProfiles] = useState<PublicProfile[]>([])
  const [intervalMs, setIntervalMs] = useState<number>(1500)
  const [paused, setPaused] = useState<boolean>(false)
  const [showQuickConnect, setShowQuickConnect] = useState<boolean>(false)
  const [qc, setQc] = useState({
    host: '127.0.0.1',
    port: 6380,
    user: '',
    password: '',
    cluster_routing: true,
  })

  const prevSampleRef = useRef<{
    ts: number
    cmds: number
    pagesRead: number
    pagesWritten: number
    endpoint: string
  } | null>(null)

  const ingestSnapshot = useCallback((snap: SnapshotPayload) => {
    setSnapshot((prev) => {
      // Preserve last fetched config if SSE tick didn't include config
      if (!snap.config && prev?.config && prev.endpoint === snap.endpoint) {
        return { ...snap, config: prev.config }
      }
      return snap
    })

    if (!snap.connected || !snap.info) return

    const cur = {
      ts: snap.timestamp_ms,
      cmds: snap.info.total_commands_processed,
      pagesRead: snap.info.pages_read,
      pagesWritten: snap.info.pages_written,
      endpoint: snap.endpoint,
    }
    const prev = prevSampleRef.current
    let opsPerSec = 0
    let pagesReadPerSec = 0
    let pagesWrittenPerSec = 0

    if (prev && prev.endpoint === cur.endpoint && cur.ts > prev.ts) {
      const dtSec = (cur.ts - prev.ts) / 1000
      opsPerSec = Math.max(0, (cur.cmds - prev.cmds) / dtSec)
      pagesReadPerSec = Math.max(0, (cur.pagesRead - prev.pagesRead) / dtSec)
      pagesWrittenPerSec = Math.max(0, (cur.pagesWritten - prev.pagesWritten) / dtSec)
    }
    if (prev && prev.endpoint !== cur.endpoint) {
      setHistory([])
    }
    prevSampleRef.current = cur

    const point: TelemetryPoint = {
      ts: cur.ts,
      opsPerSec,
      cacheHitPct: snap.info.cache_hit_rate_pct,
      pagesReadPerSec,
      pagesWrittenPerSec,
      keys: snap.info.keys,
      latencyMs: snap.latency_ms,
    }
    setHistory((h) => [...h, point].slice(-MAX_HISTORY))
  }, [])

  const fetchOnce = useCallback(async () => {
    try {
      const snap = await api.snapshot()
      ingestSnapshot(snap)
    } catch {
      // handled by SSE reconnect
    }
  }, [ingestSnapshot])

  const loadProfiles = useCallback(async () => {
    try {
      const res = await api.listProfiles()
      setProfiles(res.profiles)
    } catch {
      // ignore
    }
  }, [])

  useEffect(() => {
    loadProfiles()
    api.getConnection().then((c) => {
      setQc((prev) => ({
        ...prev,
        host: c.host,
        port: c.port,
        user: c.user || '',
        cluster_routing: c.cluster_routing,
      }))
    }).catch(() => {})
  }, [loadProfiles])

  useEffect(() => {
    if (paused) return
    const es = new EventSource(`/api/stream?interval=${intervalMs}`)
    es.addEventListener('snapshot', (ev) => {
      try {
        const snap = JSON.parse((ev as MessageEvent).data) as SnapshotPayload
        ingestSnapshot(snap)
      } catch {
        // ignore malformed tick
      }
    })
    es.onerror = () => {
      // EventSource automatically retries
    }
    return () => {
      es.close()
    }
  }, [intervalMs, paused, ingestSnapshot])

  const handleQuickConnect = async () => {
    await api.setConnection({
      host: qc.host,
      port: Number(qc.port),
      user: qc.user,
      ...(qc.password ? { password: qc.password } : { password: '' }),
      cluster_routing: qc.cluster_routing,
    })
    setShowQuickConnect(false)
    setHistory([])
    prevSampleRef.current = null
    await fetchOnce()
  }

  return (
    <div className="app-shell">
      {/* Left Sidebar */}
      <aside className="sidebar">
        <div className="brand">
          <div className="brand-mark">T</div>
          <div className="brand-text">
            <div className="brand-title">TowerDB Studio</div>
            <div className="brand-sub">v1.0.0-rc1</div>
          </div>
        </div>

        <nav className="nav-list">
          <button
            className={`nav-item ${page === 'overview' ? 'active' : ''}`}
            onClick={() => setPage('overview')}
          >
            <Activity size={17} />
            <span className="nav-label">Live Telemetry</span>
          </button>
          <button
            className={`nav-item ${page === 'cluster' ? 'active' : ''}`}
            onClick={() => setPage('cluster')}
          >
            <Network size={17} />
            <span className="nav-label">Cluster Topology</span>
          </button>
          <button
            className={`nav-item ${page === 'catalog' ? 'active' : ''}`}
            onClick={() => setPage('catalog')}
          >
            <Database size={17} />
            <span className="nav-label">Catalog &amp; Schemas</span>
          </button>
          <button
            className={`nav-item ${page === 'query' ? 'active' : ''}`}
            onClick={() => setPage('query')}
          >
            <BarChart3 size={17} />
            <span className="nav-label">Query &amp; Visualize</span>
          </button>
          <button
            className={`nav-item ${page === 'console' ? 'active' : ''}`}
            onClick={() => setPage('console')}
          >
            <Terminal size={17} />
            <span className="nav-label">RESP Console</span>
          </button>
          <button
            className={`nav-item ${page === 'maintenance' ? 'active' : ''}`}
            onClick={() => setPage('maintenance')}
          >
            <Shield size={17} />
            <span className="nav-label">Maintenance &amp; Security</span>
          </button>
        </nav>

        <div className="sidebar-footer">
          <div style={{ display: 'flex', justifyContent: 'space-between' }}>
            <span>Target</span>
            <span className="mono" style={{ color: 'var(--text)' }}>{snapshot?.endpoint ?? '—'}</span>
          </div>
          <div style={{ display: 'flex', justifyContent: 'space-between' }}>
            <span>Mode</span>
            <span className="mono" style={{ color: snapshot?.info?.cluster_enabled ? '#fbbf24' : '#38bdf8' }}>
              {snapshot?.info?.cluster_enabled ? 'Cluster' : 'Standalone'}
            </span>
          </div>
          <div style={{ display: 'flex', justifyContent: 'space-between' }}>
            <span>Transport</span>
            <span className="mono">{snapshot?.tls_enabled ? 'TLS 1.3' : 'TCP'}</span>
          </div>
        </div>
      </aside>

      {/* Top Header */}
      <header className="topbar">
        <div className="topbar-left">
          <div className="status-pill">
            <span className={`status-dot ${snapshot?.connected ? 'ok' : 'err'}`} />
            <span className="mono">{snapshot?.endpoint ?? 'Connecting...'}</span>
            {snapshot?.connected && (
              <span className="mono" style={{ color: 'var(--text-muted)', fontWeight: 500 }}>
                {snapshot.latency_ms.toFixed(1)} ms
              </span>
            )}
          </div>

          {profiles.length > 0 && (
            <select
              className="select"
              style={{ padding: '4px 8px', fontSize: 12 }}
              value={snapshot?.active_profile || ''}
              onChange={async (e) => {
                if (!e.target.value) return
                await api.activateProfile(e.target.value)
                setHistory([])
                prevSampleRef.current = null
                await fetchOnce()
              }}
            >
              <option value="">Switch profile...</option>
              {profiles.map((p) => (
                <option key={p.name} value={p.name}>
                  {p.name} ({p.host}:{p.port})
                </option>
              ))}
            </select>
          )}

          <button className="btn btn-sm" onClick={() => setShowQuickConnect(true)}>
            <Plug size={13} /> Connect
          </button>
        </div>

        <div className="topbar-right">
          {snapshot?.info?.cluster_enabled && (
            <span className="badge amber">
              Epoch #{snapshot.info.cluster_topology_epoch} · Node {snapshot.info.cluster_node_id}
            </span>
          )}
          <select
            className="select"
            style={{ padding: '4px 8px', fontSize: 12 }}
            value={intervalMs}
            onChange={(e) => setIntervalMs(Number(e.target.value))}
          >
            <option value={1000}>1s poll</option>
            <option value={1500}>1.5s poll</option>
            <option value={3000}>3s poll</option>
            <option value={5000}>5s poll</option>
          </select>
          <button
            className="btn btn-sm"
            onClick={() => setPaused((p) => !p)}
            title={paused ? 'Resume live stream' : 'Pause live stream'}
          >
            {paused ? <Play size={13} /> : <Pause size={13} />}
            {paused ? 'Paused' : 'Live'}
          </button>
        </div>
      </header>

      {/* Main Content */}
      <main className="main-scroll">
        {page === 'overview' && <OverviewPage snapshot={snapshot} history={history} />}
        {page === 'cluster' && <ClusterPage snapshot={snapshot} onRefresh={fetchOnce} />}
        {page === 'catalog' && (
          <CatalogPage
            endpoint={snapshot?.endpoint ?? '127.0.0.1:6380'}
            clusterEnabled={Boolean(snapshot?.info?.cluster_enabled)}
            onOpenQuery={(sql) => {
              setPendingQuerySQL(sql)
              setPage('query')
            }}
          />
        )}
        {page === 'query' && (
          <QueryPage
            endpoint={snapshot?.endpoint ?? '127.0.0.1:6380'}
            initialSQL={pendingQuerySQL}
            onInitialSQLConsumed={() => setPendingQuerySQL(null)}
          />
        )}
        {page === 'console' && (
          <ConsolePage
            endpoint={snapshot?.endpoint ?? '127.0.0.1:6380'}
            defaultClusterRouting={Boolean(snapshot?.info?.cluster_enabled)}
          />
        )}
        {page === 'maintenance' && (
          <MaintenancePage
            snapshot={snapshot}
            onConnectionChanged={() => {
              loadProfiles()
              fetchOnce()
            }}
          />
        )}
      </main>

      {/* Quick Connect Modal */}
      {showQuickConnect && (
        <div className="modal-backdrop" onClick={() => setShowQuickConnect(false)}>
          <div className="modal-card" onClick={(e) => e.stopPropagation()}>
            <h3 style={{ margin: 0 }}>Quick Connect to TowerDB</h3>
            <div className="form-grid">
              <div className="field">
                <label>Host</label>
                <input
                  className="input mono"
                  value={qc.host}
                  onChange={(e) => setQc({ ...qc, host: e.target.value })}
                />
              </div>
              <div className="field">
                <label>Port</label>
                <input
                  className="input mono"
                  type="number"
                  value={qc.port}
                  onChange={(e) => setQc({ ...qc, port: Number(e.target.value) })}
                />
              </div>
              <div className="field">
                <label>ACL User (optional)</label>
                <input
                  className="input mono"
                  value={qc.user}
                  onChange={(e) => setQc({ ...qc, user: e.target.value })}
                />
              </div>
              <div className="field">
                <label>Password (optional)</label>
                <input
                  className="input mono"
                  type="password"
                  value={qc.password}
                  onChange={(e) => setQc({ ...qc, password: e.target.value })}
                />
              </div>
              <label className="field full" style={{ flexDirection: 'row', alignItems: 'center', gap: 8 }}>
                <input
                  type="checkbox"
                  checked={qc.cluster_routing}
                  onChange={(e) => setQc({ ...qc, cluster_routing: e.target.checked })}
                />
                <span>Enable automatic cluster redirect routing (-MOVED / -ASK)</span>
              </label>
            </div>
            <p style={{ margin: 0, fontSize: 12, color: 'var(--text-muted)' }}>
              For TLS 1.3 mTLS certificates or persistent profiles, use the <strong>Maintenance &amp; Security</strong> tab.
            </p>
            <div style={{ display: 'flex', justifyContent: 'flex-end', gap: 8 }}>
              <button className="btn" onClick={() => setShowQuickConnect(false)}>Cancel</button>
              <button className="btn btn-primary" onClick={handleQuickConnect}>Connect</button>
            </div>
          </div>
        </div>
      )}
    </div>
  )
}
