import React, { useEffect, useRef, useState } from 'react'
import {
  CheckCircle2,
  Download,
  HardDriveUpload,
  KeyRound,
  Plus,
  RefreshCw,
  Save,
  ShieldCheck,
  Star,
  Trash2,
  Upload,
} from 'lucide-react'
import { api } from '../api'
import type { PublicProfile, SnapshotPayload } from '../types'

interface MaintenancePageProps {
  snapshot: SnapshotPayload | null
  onConnectionChanged: () => void
}

export const MaintenancePage: React.FC<MaintenancePageProps> = ({ snapshot, onConnectionChanged }) => {
  const [profiles, setProfiles] = useState<PublicProfile[]>([])
  const [profilesPath, setProfilesPath] = useState('')
  const [activeProfile, setActiveProfile] = useState('')
  const [banner, setBanner] = useState<{ kind: 'success' | 'error' | 'info'; text: string } | null>(null)
  const [busyOp, setBusyOp] = useState<string | null>(null)

  // Storage & TLS controls
  const [checkpointKey, setCheckpointKey] = useState('')
  const fileInputRef = useRef<HTMLInputElement>(null)

  // Profile Editor Modal
  const [showProfileModal, setShowProfileModal] = useState(false)
  const [form, setForm] = useState({
    name: '',
    host: '127.0.0.1',
    port: 6380,
    user: '',
    password: '',
    tls_ca: '',
    tls_cert: '',
    tls_key: '',
    tls_server_name: '',
    cluster_routing: false,
    read_only: false,
    description: '',
    set_default: false,
  })
  const [testResult, setTestResult] = useState<string | null>(null)

  const loadProfiles = async () => {
    try {
      const res = await api.listProfiles()
      setProfiles(res.profiles)
      setProfilesPath(res.path)
      setActiveProfile(res.active_profile)
    } catch (err) {
      setBanner({ kind: 'error', text: err instanceof Error ? err.message : String(err) })
    }
  }

  useEffect(() => {
    loadProfiles()
  }, [])

  const openNewProfile = () => {
    setForm({
      name: '',
      host: '127.0.0.1',
      port: 6380,
      user: '',
      password: '',
      tls_ca: '',
      tls_cert: '',
      tls_key: '',
      tls_server_name: '',
      cluster_routing: false,
      read_only: false,
      description: '',
      set_default: profiles.length === 0,
    })
    setTestResult(null)
    setShowProfileModal(true)
  }

  const openEditProfile = (p: PublicProfile) => {
    setForm({
      name: p.name,
      host: p.host,
      port: p.port,
      user: p.user || '',
      password: '',
      tls_ca: p.tls_ca || '',
      tls_cert: p.tls_cert || '',
      tls_key: p.tls_key || '',
      tls_server_name: p.tls_server_name || '',
      cluster_routing: p.cluster_routing,
      read_only: p.read_only,
      description: p.description || '',
      set_default: p.is_default,
    })
    setTestResult(null)
    setShowProfileModal(true)
  }

  const saveProfile = async () => {
    setBusyOp('save-profile')
    try {
      const payload: Record<string, unknown> = {
        ...form,
        port: Number(form.port),
      }
      if (form.password === '') {
        delete payload.password
      }
      await api.saveProfile(payload)
      setShowProfileModal(false)
      setBanner({ kind: 'success', text: `Saved profile "${form.name}".` })
      await loadProfiles()
    } catch (err) {
      setBanner({ kind: 'error', text: err instanceof Error ? err.message : String(err) })
    } finally {
      setBusyOp(null)
    }
  }

  const testFormConnection = async () => {
    setTestResult('Testing connection...')
    try {
      const res = await api.testConnection({
        host: form.host,
        port: Number(form.port),
        user: form.user,
        ...(form.password ? { password: form.password } : {}),
        tls_ca: form.tls_ca,
        tls_cert: form.tls_cert,
        tls_key: form.tls_key,
        tls_server_name: form.tls_server_name,
      })
      if (res.ok) {
        setTestResult(
          `OK (${res.latency_ms.toFixed(2)} ms) — TowerDB ${res.version || ''} · durability=${res.durability || 'n/a'} · ${res.cluster_enabled ? 'cluster' : 'standalone'}`,
        )
      } else {
        setTestResult(`Failed: ${res.error || 'unknown error'}`)
      }
    } catch (err) {
      setTestResult(`Failed: ${err instanceof Error ? err.message : String(err)}`)
    }
  }

  const handleExportBackup = async () => {
    setBusyOp('backup-export')
    setBanner(null)
    try {
      const res = await api.exportBackup()
      const url = URL.createObjectURL(res.blob)
      const a = document.createElement('a')
      a.href = url
      a.download = res.filename
      document.body.appendChild(a)
      a.click()
      a.remove()
      URL.revokeObjectURL(url)
      setBanner({
        kind: 'success',
        text: `Downloaded ${res.filename} (${res.frames} TWRLIVE1 frame(s), ${res.records} live record(s), ${res.bytes.toLocaleString()} bytes).`,
      })
    } catch (err) {
      setBanner({ kind: 'error', text: err instanceof Error ? err.message : String(err) })
    } finally {
      setBusyOp(null)
    }
  }

  const handleImportFile = async (file: File) => {
    setBusyOp('backup-import')
    setBanner(null)
    try {
      const res = await api.importBackup(file)
      setBanner({
        kind: 'success',
        text: `Restored ${file.name}: ${res.frames} frame(s), ${res.records} record(s) imported.`,
      })
      onConnectionChanged()
    } catch (err) {
      setBanner({ kind: 'error', text: err instanceof Error ? err.message : String(err) })
    } finally {
      setBusyOp(null)
      if (fileInputRef.current) fileInputRef.current.value = ''
    }
  }

  const runMaint = async (op: 'commit' | 'checkpoint' | 'tls-reload') => {
    setBusyOp(op)
    setBanner(null)
    try {
      let reply = ''
      if (op === 'commit') {
        reply = (await api.maintenanceCommit()).reply
      } else if (op === 'checkpoint') {
        reply = (await api.maintenanceCheckpoint(checkpointKey.trim())).reply
      } else {
        reply = (await api.maintenanceTLSReload()).reply
      }
      setBanner({ kind: 'success', text: `TOWER.${op.toUpperCase()} succeeded: ${reply}` })
      onConnectionChanged()
    } catch (err) {
      setBanner({ kind: 'error', text: err instanceof Error ? err.message : String(err) })
    } finally {
      setBusyOp(null)
    }
  }

  return (
    <div className="page-stack">
      <div className="section-header">
        <div>
          <h1 className="section-title">Maintenance &amp; Security</h1>
          <p className="section-sub">
            Online <span className="mono">TWRBAK01</span> backup/restore, storage commits &amp; checkpoints, zero-downtime TLS 1.3 cert reload, and saved TCP/mTLS/ACL profiles
          </p>
        </div>
      </div>

      {banner && (
        <div className={`alert ${banner.kind}`}>
          <span>{banner.text}</span>
          <button className="btn btn-sm" onClick={() => setBanner(null)}>Dismiss</button>
        </div>
      )}

      {/* Online Backup & Restore + Storage/TLS Operations */}
      <div className="charts-grid">
        <div className="card" style={{ display: 'flex', flexDirection: 'column', gap: 14 }}>
          <div className="card-header" style={{ marginBottom: 0 }}>
            <div className="card-title">
              <HardDriveUpload size={16} color="#f59e0b" />
              Online Backup &amp; Restore (<span className="mono">TWRBAK01</span>)
            </div>
            <span className="badge">CRC32C verified</span>
          </div>
          <p style={{ margin: 0, fontSize: 12.5, color: 'var(--text-muted)', lineHeight: 1.55 }}>
            Streams live non-expired records from all shards as checksummed <span className="mono">TWRLIVE1</span> frames
            without stopping traffic (requires <span className="mono">--reactor</span> mode and <span className="mono">admin</span> ACL permission when ACLs are enabled).
          </p>
          <div style={{ display: 'flex', gap: 10, flexWrap: 'wrap' }}>
            <button
              className="btn btn-primary"
              disabled={busyOp !== null || !snapshot?.connected}
              onClick={handleExportBackup}
            >
              <Download size={14} />
              {busyOp === 'backup-export' ? 'Exporting...' : 'Export Online Backup'}
            </button>
            <button
              className="btn"
              disabled={busyOp !== null || !snapshot?.connected}
              onClick={() => fileInputRef.current?.click()}
            >
              <Upload size={14} />
              {busyOp === 'backup-import' ? 'Restoring...' : 'Restore .twrbak Archive'}
            </button>
            <input
              ref={fileInputRef}
              type="file"
              accept=".twrbak,.bak,application/octet-stream"
              style={{ display: 'none' }}
              onChange={(e) => {
                const f = e.target.files?.[0]
                if (f) handleImportFile(f)
              }}
            />
          </div>
        </div>

        <div className="card" style={{ display: 'flex', flexDirection: 'column', gap: 14 }}>
          <div className="card-header" style={{ marginBottom: 0 }}>
            <div className="card-title">
              <ShieldCheck size={16} color="#10b981" />
              Storage &amp; TLS Operations
            </div>
            <span className={`badge ${snapshot?.info?.native_mtls ? 'emerald' : ''}`}>
              {snapshot?.info?.native_mtls ? 'Native mTLS Active' : 'TCP Listener'}
            </span>
          </div>

          <div style={{ display: 'flex', flexDirection: 'column', gap: 10 }}>
            <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: 10 }}>
              <div>
                <div style={{ fontWeight: 600, fontSize: 13 }}>Force Durability Commit</div>
                <div style={{ fontSize: 12, color: 'var(--text-muted)' }}>
                  Runs <span className="mono">TOWER.COMMIT</span> (single-shard servers)
                </div>
              </div>
              <button
                className="btn btn-sm"
                disabled={busyOp !== null || !snapshot?.connected}
                onClick={() => runMaint('commit')}
              >
                <Save size={13} /> Commit
              </button>
            </div>

            <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: 10 }}>
              <div style={{ flex: 1 }}>
                <div style={{ fontWeight: 600, fontSize: 13 }}>Queue Checkpoint / Ring Compaction</div>
                <div style={{ fontSize: 12, color: 'var(--text-muted)' }}>
                  Runs <span className="mono">TOWER.CHECKPOINT [routing-key]</span>
                </div>
              </div>
              <input
                className="input mono"
                style={{ width: 150, padding: '4px 8px', fontSize: 12 }}
                placeholder="optional key"
                value={checkpointKey}
                onChange={(e) => setCheckpointKey(e.target.value)}
              />
              <button
                className="btn btn-sm"
                disabled={busyOp !== null || !snapshot?.connected}
                onClick={() => runMaint('checkpoint')}
              >
                <RefreshCw size={13} /> Checkpoint
              </button>
            </div>

            <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: 10 }}>
              <div>
                <div style={{ fontWeight: 600, fontSize: 13 }}>Zero-Downtime TLS Certificate Reload</div>
                <div style={{ fontSize: 12, color: 'var(--text-muted)' }}>
                  Runs <span className="mono">TOWER.TLS.RELOAD</span> to atomically swap <span className="mono">SSL_CTX</span>
                </div>
              </div>
              <button
                className="btn btn-sm"
                disabled={busyOp !== null || !snapshot?.connected}
                onClick={() => runMaint('tls-reload')}
              >
                <KeyRound size={13} /> Reload TLS
              </button>
            </div>
          </div>
        </div>
      </div>

      {/* Saved Connection Profiles */}
      <div className="card">
        <div className="card-header">
          <div>
            <div className="card-title">Saved Connection Profiles ({profiles.length})</div>
            {profilesPath && (
              <div className="mono" style={{ fontSize: 11.5, color: 'var(--text-dim)', marginTop: 2 }}>
                {profilesPath}
              </div>
            )}
          </div>
          <button className="btn btn-primary btn-sm" onClick={openNewProfile}>
            <Plus size={14} /> New Profile
          </button>
        </div>

        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>Name</th>
                <th>Endpoint</th>
                <th>Auth / ACL</th>
                <th>Transport</th>
                <th>Flags</th>
                <th>Actions</th>
              </tr>
            </thead>
            <tbody>
              {profiles.map((p) => (
                <tr key={p.name}>
                  <td>
                    <div style={{ display: 'flex', alignItems: 'center', gap: 6 }}>
                      <span className="mono" style={{ fontWeight: 700 }}>{p.name}</span>
                      {p.is_default && <span className="badge amber">default</span>}
                      {activeProfile === p.name && <span className="badge emerald">active</span>}
                    </div>
                    {p.description && (
                      <div style={{ fontSize: 11.5, color: 'var(--text-muted)' }}>{p.description}</div>
                    )}
                  </td>
                  <td className="mono">{p.host}:{p.port}</td>
                  <td className="mono" style={{ fontSize: 12 }}>
                    {p.user ? `${p.user} (ACL)` : p.has_password ? 'password' : 'none'}
                  </td>
                  <td>
                    <span className={`badge ${p.tls_enabled ? 'emerald' : ''}`}>
                      {p.tls_enabled ? 'TLS 1.3 mTLS' : 'TCP'}
                    </span>
                  </td>
                  <td>
                    <div style={{ display: 'flex', gap: 4 }}>
                      {p.cluster_routing && <span className="badge sky">cluster</span>}
                      {p.read_only && <span className="badge violet">readonly</span>}
                      {!p.cluster_routing && !p.read_only && <span style={{ color: 'var(--text-dim)' }}>—</span>}
                    </div>
                  </td>
                  <td>
                    <div style={{ display: 'flex', gap: 5 }}>
                      <button
                        className="btn btn-sm"
                        onClick={async () => {
                          await api.activateProfile(p.name)
                          setActiveProfile(p.name)
                          setBanner({ kind: 'success', text: `Switched active connection to profile "${p.name}".` })
                          onConnectionChanged()
                        }}
                      >
                        <CheckCircle2 size={12} /> Connect
                      </button>
                      <button className="btn btn-sm" onClick={() => openEditProfile(p)}>Edit</button>
                      {!p.is_default && (
                        <button
                          className="btn btn-sm"
                          title="Set Default"
                          onClick={async () => {
                            await api.setDefaultProfile(p.name)
                            await loadProfiles()
                          }}
                        >
                          <Star size={12} />
                        </button>
                      )}
                      <button
                        className="btn btn-sm btn-danger"
                        title="Delete Profile"
                        onClick={async () => {
                          await api.deleteProfile(p.name)
                          await loadProfiles()
                        }}
                      >
                        <Trash2 size={12} />
                      </button>
                    </div>
                  </td>
                </tr>
              ))}
              {profiles.length === 0 && (
                <tr>
                  <td colSpan={6} style={{ textAlign: 'center', color: 'var(--text-muted)', padding: 24 }}>
                    No saved profiles yet. Create a profile for local, staging, or TLS 1.3 mTLS clusters.
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
      </div>

      {/* Save/Edit Profile Modal */}
      {showProfileModal && (
        <div className="modal-backdrop" onClick={() => setShowProfileModal(false)}>
          <div className="modal-card" style={{ maxWidth: 580 }} onClick={(e) => e.stopPropagation()}>
            <h3 style={{ margin: 0 }}>Connection Profile</h3>
            <div className="form-grid">
              <div className="field">
                <label>Profile Name</label>
                <input
                  className="input mono"
                  placeholder="prod-adtech-us"
                  value={form.name}
                  onChange={(e) => setForm({ ...form, name: e.target.value })}
                />
              </div>
              <div className="field">
                <label>Description</label>
                <input
                  className="input"
                  placeholder="Optional note"
                  value={form.description}
                  onChange={(e) => setForm({ ...form, description: e.target.value })}
                />
              </div>
              <div className="field">
                <label>Host</label>
                <input
                  className="input mono"
                  value={form.host}
                  onChange={(e) => setForm({ ...form, host: e.target.value })}
                />
              </div>
              <div className="field">
                <label>Port</label>
                <input
                  className="input mono"
                  type="number"
                  value={form.port}
                  onChange={(e) => setForm({ ...form, port: Number(e.target.value) })}
                />
              </div>
              <div className="field">
                <label>ACL Username (optional, 2-arg AUTH)</label>
                <input
                  className="input mono"
                  placeholder="admin"
                  value={form.user}
                  onChange={(e) => setForm({ ...form, user: e.target.value })}
                />
              </div>
              <div className="field">
                <label>Password (leave blank to keep unchanged)</label>
                <input
                  className="input mono"
                  type="password"
                  placeholder="••••••••"
                  value={form.password}
                  onChange={(e) => setForm({ ...form, password: e.target.value })}
                />
              </div>
              <div className="field full">
                <label>TLS 1.3 CA Certificate Path (optional)</label>
                <input
                  className="input mono"
                  placeholder="/etc/towerdb/ca.pem"
                  value={form.tls_ca}
                  onChange={(e) => setForm({ ...form, tls_ca: e.target.value })}
                />
              </div>
              <div className="field">
                <label>mTLS Client Cert Path</label>
                <input
                  className="input mono"
                  placeholder="/etc/towerdb/client.pem"
                  value={form.tls_cert}
                  onChange={(e) => setForm({ ...form, tls_cert: e.target.value })}
                />
              </div>
              <div className="field">
                <label>mTLS Client Key Path</label>
                <input
                  className="input mono"
                  placeholder="/etc/towerdb/client.key"
                  value={form.tls_key}
                  onChange={(e) => setForm({ ...form, tls_key: e.target.value })}
                />
              </div>
              <label style={{ display: 'flex', alignItems: 'center', gap: 6, fontSize: 12.5 }}>
                <input
                  type="checkbox"
                  checked={form.cluster_routing}
                  onChange={(e) => setForm({ ...form, cluster_routing: e.target.checked })}
                />
                Cluster auto-routing
              </label>
              <label style={{ display: 'flex', alignItems: 'center', gap: 6, fontSize: 12.5 }}>
                <input
                  type="checkbox"
                  checked={form.set_default}
                  onChange={(e) => setForm({ ...form, set_default: e.target.checked })}
                />
                Set as default profile
              </label>
            </div>

            {testResult && (
              <div className={`alert ${testResult.startsWith('OK') ? 'success' : 'error'}`} style={{ fontSize: 12 }}>
                <span className="mono">{testResult}</span>
              </div>
            )}

            <div style={{ display: 'flex', justifyContent: 'space-between', gap: 8 }}>
              <button className="btn" onClick={testFormConnection}>Test Connection</button>
              <div style={{ display: 'flex', gap: 8 }}>
                <button className="btn" onClick={() => setShowProfileModal(false)}>Cancel</button>
                <button
                  className="btn btn-primary"
                  disabled={!form.name.trim() || busyOp !== null}
                  onClick={saveProfile}
                >
                  Save Profile
                </button>
              </div>
            </div>
          </div>
        </div>
      )}
    </div>
  )
}
