import React, { useMemo, useState } from 'react'
import {
  ArrowLeftRight,
  GitBranch,
  Network,
  Plus,
  RefreshCw,
  Server,
  ShieldAlert,
  Split,
  Trash2,
} from 'lucide-react'
import { api } from '../api'
import type { G0Partition, SnapshotPayload } from '../types'

interface ClusterPageProps {
  snapshot: SnapshotPayload | null
  onRefresh: () => void
}

const NODE_COLORS = ['#f59e0b', '#38bdf8', '#10b981', '#a78bfa', '#fb7185', '#2dd4bf', '#f97316', '#818cf8']

function colorForNode(nodeId: number): string {
  if (nodeId <= 0) return '#475569'
  return NODE_COLORS[(nodeId - 1) % NODE_COLORS.length]
}

type ModalState =
  | null
  | { type: 'rebalance'; part: G0Partition }
  | { type: 'failover'; part: G0Partition }
  | { type: 'add-replica'; part: G0Partition }
  | { type: 'remove-replica'; part: G0Partition }
  | { type: 'split'; part: G0Partition }
  | { type: 'migrate' }
  | { type: 'drain'; nodeId: number }

export const ClusterPage: React.FC<ClusterPageProps> = ({ snapshot, onRefresh }) => {
  const [selectedPid, setSelectedPid] = useState<number | null>(null)
  const [modal, setModal] = useState<ModalState>(null)
  const [busy, setBusy] = useState(false)
  const [banner, setBanner] = useState<{ kind: 'success' | 'error'; text: string } | null>(null)

  // Modal form fields
  const [targetNode, setTargetNode] = useState<number>(1)
  const [ownerCore, setOwnerCore] = useState<number>(0)
  const [force, setForce] = useState<boolean>(false)
  const [splitSlot, setSplitSlot] = useState<string>('')
  const [migSrc, setMigSrc] = useState<number>(0)
  const [migDst, setMigDst] = useState<number>(1)
  const [migLo, setMigLo] = useState<number>(0)
  const [migHi, setMigHi] = useState<number>(0)

  const info = snapshot?.info
  const topo = snapshot?.topology
  const clusterInfo = snapshot?.cluster_info

  const nodeStats = useMemo(() => {
    const map = new Map<number, { primaries: number; replicas: number; slots: number }>()
    if (!topo) return map
    for (const n of topo.nodes) {
      map.set(n.node_id, { primaries: 0, replicas: 0, slots: 0 })
    }
    for (const p of topo.partitions) {
      const pm = map.get(p.primary_node)
      if (pm) {
        pm.primaries++
        pm.slots += p.slot_end - p.slot_start + 1
      }
      for (const r of p.replicas) {
        const rm = map.get(r)
        if (rm) rm.replicas++
      }
    }
    return map
  }, [topo])

  const openModal = (next: ModalState) => {
    setBanner(null)
    setForce(false)
    setOwnerCore(0)
    setSplitSlot('')
    if (next && 'part' in next) {
      const alt =
        next.part.isr.find((id) => id !== next.part.primary_node) ??
        topo?.nodes.find((n) => n.node_id !== next.part.primary_node)?.node_id ??
        1
      setTargetNode(alt)
      if (next.type === 'add-replica' && topo) {
        const nonRep = topo.nodes.find((n) => !next.part.replicas.includes(n.node_id))
        if (nonRep) setTargetNode(nonRep.node_id)
      }
      if (next.type === 'remove-replica') {
        const removable = next.part.replicas.find((id) => id !== next.part.primary_node) ?? next.part.replicas[0] ?? 1
        setTargetNode(removable)
      }
    }
    if (next?.type === 'migrate' && topo && topo.partitions.length >= 2) {
      setMigSrc(topo.partitions[0].partition_id)
      setMigDst(topo.partitions[1].partition_id)
      setMigLo(topo.partitions[0].slot_start)
      setMigHi(Math.min(topo.partitions[0].slot_end, topo.partitions[0].slot_start + 15))
    }
    setModal(next)
  }

  const runAction = async (fn: () => Promise<string>) => {
    setBusy(true)
    setBanner(null)
    try {
      const msg = await fn()
      setBanner({ kind: 'success', text: msg })
      setModal(null)
      onRefresh()
    } catch (err) {
      setBanner({ kind: 'error', text: err instanceof Error ? err.message : String(err) })
    } finally {
      setBusy(false)
    }
  }

  if (!info?.cluster_enabled || !topo) {
    return (
      <div className="page-stack">
        <div className="section-header">
          <div>
            <h1 className="section-title">Cluster Topology &amp; Admin</h1>
            <p className="section-sub">Group 0 Primary-Backup topology, slot routing, ISR health, and online administration</p>
          </div>
        </div>
        <div className="card" style={{ padding: 28, display: 'flex', flexDirection: 'column', gap: 12 }}>
          <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
            <Network size={20} color="#f59e0b" />
            <h2 style={{ margin: 0, fontSize: 16 }}>Standalone Node Connected</h2>
          </div>
          <p style={{ margin: 0, color: 'var(--text-muted)', lineHeight: 1.6 }}>
            The active target <span className="mono">{snapshot?.endpoint ?? '—'}</span> is running in standalone mode (
            <span className="mono">cluster_enabled: 0</span>). Launch <span className="mono">towerd</span> with{' '}
            <span className="mono">--cluster-mode</span> to unlock Group 0 topology visualization, slot maps, rebalance,
            failover, node drain, partition splits, and online slot migration.
          </p>
          <pre
            className="mono"
            style={{
              background: '#070a10',
              border: '1px solid var(--border)',
              borderRadius: 8,
              padding: 14,
              fontSize: 12,
              overflowX: 'auto',
              color: '#93c5fd',
              margin: 0,
            }}
          >{`./build/towerd --cluster-mode --reactor --ring --shards 2 \\
  --file build/node1/db --port 6381 \\
  --repl-node-id 1 --repl-host 127.0.0.1 --repl-listen 127.0.0.1:16381 \\
  --g0-voter-id 1 --g0-voters 1=127.0.0.1:6381 --g0-partitions 2 --g0-rf 1`}</pre>
        </div>
      </div>
    )
  }

  const totalSlots = topo.slots || 16384
  const aliveCount = topo.nodes.filter((n) => n.alive).length

  return (
    <div className="page-stack">
      <div className="section-header">
        <div>
          <h1 className="section-title">Cluster Topology &amp; Admin</h1>
          <p className="section-sub">
            Group 0 topology epoch <span className="mono">#{topo.topology_epoch}</span> ·{' '}
            <span className="mono">{topo.scheme}</span> ({totalSlots.toLocaleString()} slots)
          </p>
        </div>
        <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap' }}>
          <button
            className="btn"
            disabled={topo.partitions.length < 2}
            onClick={() => openModal({ type: 'migrate' })}
          >
            <ArrowLeftRight size={14} />
            Migrate Slots
          </button>
          <button className="btn" onClick={onRefresh}>
            <RefreshCw size={14} />
            Refresh
          </button>
        </div>
      </div>

      {banner && (
        <div className={`alert ${banner.kind}`}>
          <span>{banner.text}</span>
          <button className="btn btn-sm" onClick={() => setBanner(null)}>Dismiss</button>
        </div>
      )}

      {/* Cluster Health Summary */}
      <div className="kpi-grid">
        <div className="kpi-card">
          <div className="kpi-label">Cluster State</div>
          <div className="kpi-value" style={{ color: clusterInfo?.state === 'ok' ? '#34d399' : '#fb7185' }}>
            {(clusterInfo?.state || 'ok').toUpperCase()}
          </div>
          <div className="kpi-meta mono">
            slots ok: {clusterInfo?.slots_ok ?? totalSlots} / {clusterInfo?.slots_assigned ?? totalSlots}
          </div>
        </div>
        <div className="kpi-card">
          <div className="kpi-label">Nodes Alive</div>
          <div className="kpi-value">
            {aliveCount} <span style={{ fontSize: 16, color: 'var(--text-muted)' }}>/ {topo.nodes.length}</span>
          </div>
          <div className="kpi-meta mono">
            local node #{info.cluster_node_id} {info.cluster_g0_leader ? '· G0 Leader' : ''}
          </div>
        </div>
        <div className="kpi-card">
          <div className="kpi-label">Partitions &amp; RF</div>
          <div className="kpi-value">
            {topo.partitions.length} <span style={{ fontSize: 15, color: 'var(--text-muted)' }}>RF={topo.rf}</span>
          </div>
          <div className="kpi-meta mono">
            {info.cluster_g0_raft ? 'libraft 3-voter' : 'embedded G0'} ·{' '}
            {info.cluster_auto_failover ? 'auto-failover ON' : 'auto-failover OFF'}
          </div>
        </div>
        <div className="kpi-card">
          <div className="kpi-label">Topology Epoch</div>
          <div className="kpi-value mono">{topo.topology_epoch}</div>
          <div className="kpi-meta mono">scheme: {topo.scheme}</div>
        </div>
      </div>

      {/* Visual Slot Allocation Bar */}
      <div className="card">
        <div className="card-header">
          <div className="card-title">
            <GitBranch size={15} color="#f59e0b" />
            Hash Slot Distribution (0 – {totalSlots - 1})
          </div>
          <div style={{ display: 'flex', gap: 10, flexWrap: 'wrap' }}>
            {topo.nodes.map((n) => (
              <span key={n.node_id} style={{ display: 'inline-flex', alignItems: 'center', gap: 5, fontSize: 12 }}>
                <span
                  style={{
                    width: 10,
                    height: 10,
                    borderRadius: 3,
                    background: colorForNode(n.node_id),
                    display: 'inline-block',
                  }}
                />
                <span className="mono">n{n.node_id}</span>
              </span>
            ))}
          </div>
        </div>
        <div className="slot-bar">
          {topo.partitions.map((p) => {
            const widthPct = ((p.slot_end - p.slot_start + 1) / totalSlots) * 100
            const selected = selectedPid === p.partition_id
            return (
              <button
                key={p.partition_id}
                className={`slot-seg ${selected ? 'selected' : ''}`}
                style={{
                  width: `${widthPct}%`,
                  background: colorForNode(p.primary_node),
                }}
                title={`Partition ${p.partition_id} | Slots ${p.slot_start}-${p.slot_end} | Primary Node ${p.primary_node}:${p.owner_core}`}
                onClick={() => setSelectedPid(selected ? null : p.partition_id)}
              >
                {widthPct > 6 ? `P${p.partition_id} (n${p.primary_node})` : ''}
              </button>
            )
          })}
        </div>
        {selectedPid !== null && (
          <div style={{ marginTop: 8, fontSize: 12, color: 'var(--text-muted)', display: 'flex', alignItems: 'center', justifyContent: 'space-between' }}>
            <span>Highlighting Partition #{selectedPid} in the table below.</span>
            <button className="btn btn-sm" onClick={() => setSelectedPid(null)}>Clear filter</button>
          </div>
        )}
      </div>

      {/* Node Cards */}
      <div>
        <div className="card-title" style={{ marginBottom: 10 }}>
          <Server size={15} color="#38bdf8" />
          Cluster Nodes ({topo.nodes.length})
        </div>
        <div className="kpi-grid" style={{ gridTemplateColumns: 'repeat(auto-fit, minmax(260px, 1fr))' }}>
          {topo.nodes.map((n) => {
            const st = nodeStats.get(n.node_id) ?? { primaries: 0, replicas: 0, slots: 0 }
            return (
              <div
                key={n.node_id}
                className="card"
                style={{
                  borderLeft: `3px solid ${colorForNode(n.node_id)}`,
                  display: 'flex',
                  flexDirection: 'column',
                  gap: 10,
                }}
              >
                <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between' }}>
                  <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
                    <span className={`status-dot ${n.alive ? 'ok' : 'err'}`} />
                    <span className="mono" style={{ fontWeight: 700, fontSize: 15 }}>Node {n.node_id}</span>
                    {n.node_id === info.cluster_node_id && <span className="badge amber">connected</span>}
                  </div>
                  <span className={`badge ${n.alive ? 'emerald' : 'rose'}`}>
                    {n.alive ? 'ALIVE' : 'DEAD'}
                  </span>
                </div>
                <div className="mono" style={{ fontSize: 12, color: 'var(--text-muted)' }}>
                  client: {n.host}:{n.client_port} · repl: {n.repl_port} · cores: {n.owner_cores}
                </div>
                <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', marginTop: 2 }}>
                  <div style={{ display: 'flex', gap: 8 }}>
                    <span className="badge">{st.primaries} primary</span>
                    <span className="badge">{st.replicas} replica</span>
                  </div>
                  <button
                    className="btn btn-sm"
                    disabled={st.primaries === 0 || !n.alive}
                    onClick={() => openModal({ type: 'drain', nodeId: n.node_id })}
                  >
                    Drain Node
                  </button>
                </div>
              </div>
            )
          })}
        </div>
      </div>

      {/* Partition & ISR Table */}
      <div className="card">
        <div className="card-header">
          <div className="card-title">Partitions &amp; ISR Matrix ({topo.partitions.length})</div>
        </div>
        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>PID</th>
                <th>Slot Range</th>
                <th>Primary</th>
                <th>Epoch</th>
                <th>ISR / Replicas</th>
                <th>Actions</th>
              </tr>
            </thead>
            <tbody>
              {topo.partitions
                .filter((p) => selectedPid === null || p.partition_id === selectedPid)
                .map((p) => {
                  const underReplicated = p.isr.length < p.replicas.length
                  return (
                    <tr key={p.partition_id}>
                      <td className="mono" style={{ fontWeight: 700 }}>P{p.partition_id}</td>
                      <td className="mono">
                        {p.slot_start} – {p.slot_end}{' '}
                        <span style={{ color: 'var(--text-dim)', fontSize: 11.5 }}>
                          ({(p.slot_end - p.slot_start + 1).toLocaleString()})
                        </span>
                      </td>
                      <td>
                        <span
                          className="badge"
                          style={{
                            borderColor: colorForNode(p.primary_node),
                            color: colorForNode(p.primary_node),
                          }}
                        >
                          node {p.primary_node}:c{p.owner_core}
                        </span>
                      </td>
                      <td className="mono">{p.epoch}</td>
                      <td>
                        <div style={{ display: 'flex', gap: 5, flexWrap: 'wrap', alignItems: 'center' }}>
                          {p.replicas.map((r) => {
                            const inISR = p.isr.includes(r)
                            return (
                              <span key={r} className={`badge ${inISR ? 'emerald' : 'rose'}`}>
                                n{r} {inISR ? 'ISR' : 'LAG'}
                              </span>
                            )
                          })}
                          {underReplicated && <span className="badge rose">under-replicated</span>}
                        </div>
                      </td>
                      <td>
                        <div style={{ display: 'flex', gap: 5, flexWrap: 'wrap' }}>
                          <button className="btn btn-sm" onClick={() => openModal({ type: 'rebalance', part: p })}>
                            Rebalance
                          </button>
                          <button className="btn btn-sm" onClick={() => openModal({ type: 'failover', part: p })}>
                            Failover
                          </button>
                          <button
                            className="btn btn-sm"
                            title="Add Replica"
                            onClick={() => openModal({ type: 'add-replica', part: p })}
                          >
                            <Plus size={12} /> Rep
                          </button>
                          <button
                            className="btn btn-sm"
                            title="Remove Replica"
                            disabled={p.replicas.length <= 1}
                            onClick={() => openModal({ type: 'remove-replica', part: p })}
                          >
                            <Trash2 size={12} />
                          </button>
                          <button
                            className="btn btn-sm"
                            title="Split Partition"
                            onClick={() => openModal({ type: 'split', part: p })}
                          >
                            <Split size={12} /> Split
                          </button>
                        </div>
                      </td>
                    </tr>
                  )
                })}
            </tbody>
          </table>
        </div>
      </div>

      {/* Action Modals */}
      {modal && (
        <div className="modal-backdrop" onClick={() => !busy && setModal(null)}>
          <div className="modal-card" onClick={(e) => e.stopPropagation()}>
            {modal.type === 'rebalance' && (
              <>
                <h3 style={{ margin: 0 }}>Rebalance Partition P{modal.part.partition_id}</h3>
                <p style={{ margin: 0, fontSize: 12.5, color: 'var(--text-muted)' }}>
                  Transfer primary ownership via <span className="mono">G0.REBALANCE</span>. Current primary: Node{' '}
                  {modal.part.primary_node}.
                </p>
                <div className="form-grid">
                  <div className="field">
                    <label>New Primary Node</label>
                    <select className="select" value={targetNode} onChange={(e) => setTargetNode(Number(e.target.value))}>
                      {topo.nodes.map((n) => (
                        <option key={n.node_id} value={n.node_id}>
                          Node {n.node_id} ({n.host}:{n.client_port}) {modal.part.isr.includes(n.node_id) ? '[ISR]' : ''}
                        </option>
                      ))}
                    </select>
                  </div>
                  <div className="field">
                    <label>Owner Core</label>
                    <input
                      className="input mono"
                      type="number"
                      min={0}
                      value={ownerCore}
                      onChange={(e) => setOwnerCore(Number(e.target.value))}
                    />
                  </div>
                  <label className="field full" style={{ flexDirection: 'row', alignItems: 'center', gap: 8 }}>
                    <input type="checkbox" checked={force} onChange={(e) => setForce(e.target.checked)} />
                    <span>Pass FORCE flag (bypass ISR restriction)</span>
                  </label>
                </div>
                <div style={{ display: 'flex', justifyContent: 'flex-end', gap: 8 }}>
                  <button className="btn" disabled={busy} onClick={() => setModal(null)}>Cancel</button>
                  <button
                    className="btn btn-primary"
                    disabled={busy}
                    onClick={() =>
                      runAction(async () => {
                        const r = await api.clusterRebalance({
                          partition_id: modal.part.partition_id,
                          new_primary: targetNode,
                          owner_core: ownerCore,
                          force,
                        })
                        return `Rebalanced P${modal.part.partition_id} -> Node ${targetNode}:${ownerCore} (epoch=${r.epoch})`
                      })
                    }
                  >
                    {busy ? 'Executing...' : 'Confirm Rebalance'}
                  </button>
                </div>
              </>
            )}

            {modal.type === 'failover' && (
              <>
                <h3 style={{ margin: 0, display: 'flex', alignItems: 'center', gap: 8 }}>
                  <ShieldAlert size={18} color="#fb7185" />
                  Failover Partition P{modal.part.partition_id}
                </h3>
                <p style={{ margin: 0, fontSize: 12.5, color: 'var(--text-muted)' }}>
                  Promote a replica via <span className="mono">G0.FAILOVER</span>. Use FORCE only when overriding an active leader lease.
                </p>
                <div className="form-grid">
                  <div className="field full">
                    <label>Target Primary Node</label>
                    <select className="select" value={targetNode} onChange={(e) => setTargetNode(Number(e.target.value))}>
                      {topo.nodes.map((n) => (
                        <option key={n.node_id} value={n.node_id}>
                          Node {n.node_id} ({n.alive ? 'alive' : 'dead'}) {modal.part.isr.includes(n.node_id) ? '[ISR]' : ''}
                        </option>
                      ))}
                    </select>
                  </div>
                  <label className="field full" style={{ flexDirection: 'row', alignItems: 'center', gap: 8 }}>
                    <input type="checkbox" checked={force} onChange={(e) => setForce(e.target.checked)} />
                    <span>FORCE failover (ignore lease expiration)</span>
                  </label>
                </div>
                <div style={{ display: 'flex', justifyContent: 'flex-end', gap: 8 }}>
                  <button className="btn" disabled={busy} onClick={() => setModal(null)}>Cancel</button>
                  <button
                    className="btn btn-danger"
                    disabled={busy}
                    onClick={() =>
                      runAction(async () => {
                        const r = await api.clusterFailover({
                          partition_id: modal.part.partition_id,
                          new_primary: targetNode,
                          force,
                        })
                        return `Failover completed for P${modal.part.partition_id} -> Node ${targetNode} (epoch=${r.epoch})`
                      })
                    }
                  >
                    {busy ? 'Failing over...' : 'Trigger Failover'}
                  </button>
                </div>
              </>
            )}

            {modal.type === 'add-replica' && (
              <>
                <h3 style={{ margin: 0 }}>Add Replica to P{modal.part.partition_id}</h3>
                <div className="field">
                  <label>Node ID</label>
                  <select className="select" value={targetNode} onChange={(e) => setTargetNode(Number(e.target.value))}>
                    {topo.nodes.map((n) => (
                      <option key={n.node_id} value={n.node_id}>
                        Node {n.node_id} ({n.host}:{n.client_port})
                      </option>
                    ))}
                  </select>
                </div>
                <div style={{ display: 'flex', justifyContent: 'flex-end', gap: 8 }}>
                  <button className="btn" disabled={busy} onClick={() => setModal(null)}>Cancel</button>
                  <button
                    className="btn btn-primary"
                    disabled={busy}
                    onClick={() =>
                      runAction(async () => {
                        await api.clusterAddReplica(modal.part.partition_id, targetNode)
                        return `Added Node ${targetNode} as replica of P${modal.part.partition_id}`
                      })
                    }
                  >
                    Add Replica
                  </button>
                </div>
              </>
            )}

            {modal.type === 'remove-replica' && (
              <>
                <h3 style={{ margin: 0 }}>Remove Replica from P{modal.part.partition_id}</h3>
                <div className="field">
                  <label>Replica Node ID</label>
                  <select className="select" value={targetNode} onChange={(e) => setTargetNode(Number(e.target.value))}>
                    {modal.part.replicas.map((rid) => (
                      <option key={rid} value={rid}>
                        Node {rid} {rid === modal.part.primary_node ? '(current primary)' : ''}
                      </option>
                    ))}
                  </select>
                </div>
                <div style={{ display: 'flex', justifyContent: 'flex-end', gap: 8 }}>
                  <button className="btn" disabled={busy} onClick={() => setModal(null)}>Cancel</button>
                  <button
                    className="btn btn-danger"
                    disabled={busy}
                    onClick={() =>
                      runAction(async () => {
                        await api.clusterRemoveReplica(modal.part.partition_id, targetNode)
                        return `Removed Node ${targetNode} from P${modal.part.partition_id}`
                      })
                    }
                  >
                    Remove Replica
                  </button>
                </div>
              </>
            )}

            {modal.type === 'split' && (
              <>
                <h3 style={{ margin: 0 }}>Split Partition P{modal.part.partition_id}</h3>
                <p style={{ margin: 0, fontSize: 12.5, color: 'var(--text-muted)' }}>
                  Current slot range: <span className="mono">{modal.part.slot_start} – {modal.part.slot_end}</span>. Leave split slot blank to split at the midpoint.
                </p>
                <div className="field">
                  <label>Optional Split Slot</label>
                  <input
                    className="input mono"
                    placeholder={`e.g. ${Math.floor((modal.part.slot_start + modal.part.slot_end) / 2)}`}
                    value={splitSlot}
                    onChange={(e) => setSplitSlot(e.target.value)}
                  />
                </div>
                <div style={{ display: 'flex', justifyContent: 'flex-end', gap: 8 }}>
                  <button className="btn" disabled={busy} onClick={() => setModal(null)}>Cancel</button>
                  <button
                    className="btn btn-primary"
                    disabled={busy}
                    onClick={() =>
                      runAction(async () => {
                        const slotNum = splitSlot.trim() === '' ? undefined : Number(splitSlot)
                        const res = await api.clusterSplit(modal.part.partition_id, slotNum)
                        return `Split P${modal.part.partition_id} -> created new partition ${res.new_partition}`
                      })
                    }
                  >
                    Split Partition
                  </button>
                </div>
              </>
            )}

            {modal.type === 'drain' && (
              <>
                <h3 style={{ margin: 0 }}>Drain Node {modal.nodeId}</h3>
                <p style={{ margin: 0, fontSize: 12.5, color: 'var(--text-muted)' }}>
                  Gracefully hands off every primary partition hosted on Node {modal.nodeId} to its lowest-ID alive ISR backup via <span className="mono">G0.REBALANCE</span>.
                </p>
                <div style={{ display: 'flex', justifyContent: 'flex-end', gap: 8 }}>
                  <button className="btn" disabled={busy} onClick={() => setModal(null)}>Cancel</button>
                  <button
                    className="btn btn-primary"
                    disabled={busy}
                    onClick={() =>
                      runAction(async () => {
                        const res = await api.clusterDrain(modal.nodeId)
                        return `Drained Node ${modal.nodeId}: handed off ${res.moved} partition(s).`
                      })
                    }
                  >
                    {busy ? 'Draining...' : `Drain Node ${modal.nodeId}`}
                  </button>
                </div>
              </>
            )}

            {modal.type === 'migrate' && (
              <>
                <h3 style={{ margin: 0 }}>Online Slot Migration</h3>
                <p style={{ margin: 0, fontSize: 12.5, color: 'var(--text-muted)' }}>
                  Marks slots migrating, exports live <span className="mono">TWRLIVE1</span> frames from source primary, imports onto destination primary, clears migrating flags, and prunes source slots.
                </p>
                <div className="form-grid">
                  <div className="field">
                    <label>Source Partition</label>
                    <select className="select" value={migSrc} onChange={(e) => setMigSrc(Number(e.target.value))}>
                      {topo.partitions.map((p) => (
                        <option key={p.partition_id} value={p.partition_id}>
                          P{p.partition_id} ({p.slot_start}-{p.slot_end}, n{p.primary_node})
                        </option>
                      ))}
                    </select>
                  </div>
                  <div className="field">
                    <label>Destination Partition</label>
                    <select className="select" value={migDst} onChange={(e) => setMigDst(Number(e.target.value))}>
                      {topo.partitions.map((p) => (
                        <option key={p.partition_id} value={p.partition_id}>
                          P{p.partition_id} ({p.slot_start}-{p.slot_end}, n{p.primary_node})
                        </option>
                      ))}
                    </select>
                  </div>
                  <div className="field">
                    <label>Slot Start (inclusive)</label>
                    <input className="input mono" type="number" min={0} max={totalSlots - 1} value={migLo} onChange={(e) => setMigLo(Number(e.target.value))} />
                  </div>
                  <div className="field">
                    <label>Slot End (inclusive)</label>
                    <input className="input mono" type="number" min={0} max={totalSlots - 1} value={migHi} onChange={(e) => setMigHi(Number(e.target.value))} />
                  </div>
                </div>
                <div style={{ display: 'flex', justifyContent: 'flex-end', gap: 8 }}>
                  <button className="btn" disabled={busy} onClick={() => setModal(null)}>Cancel</button>
                  <button
                    className="btn btn-primary"
                    disabled={busy}
                    onClick={() =>
                      runAction(async () => {
                        const res = await api.clusterMigrateSlots({
                          src_partition: migSrc,
                          dst_partition: migDst,
                          slot_lo: migLo,
                          slot_hi: migHi,
                        })
                        const r = res.result
                        return `Migrated slots ${r.slot_lo}-${r.slot_hi} (P${r.src_partition} -> P${r.dst_partition}): frames=${r.frames}, imported=${r.imported}, pruned=${r.pruned}`
                      })
                    }
                  >
                    {busy ? 'Migrating...' : 'Run Slot Migration'}
                  </button>
                </div>
              </>
            )}
          </div>
        </div>
      )}
    </div>
  )
}
