import React, { useMemo, useState } from 'react'
import type { BucketCount, ColumnMeta, QueryResult } from '../types'

const PALETTE = [
  '#f59e0b',
  '#38bdf8',
  '#10b981',
  '#a78bfa',
  '#fb7185',
  '#2dd4bf',
  '#f97316',
  '#818cf8',
  '#eab308',
  '#22d3ee',
]

function toNum(v: unknown): number {
  if (typeof v === 'number' && Number.isFinite(v)) return v
  if (typeof v === 'string') {
    const n = Number(v)
    if (Number.isFinite(n)) return n
  }
  return 0
}

function fmtNum(v: number): string {
  if (Math.abs(v) >= 1_000_000) return `${(v / 1_000_000).toFixed(2)}M`
  if (Math.abs(v) >= 10_000) return `${(v / 1_000).toFixed(1)}k`
  if (Number.isInteger(v)) return v.toLocaleString()
  return v.toFixed(2)
}

export const DistributionBarCard: React.FC<{
  title: string
  subtitle?: string
  buckets: BucketCount[]
  accent?: string
  onSelectBucket?: (label: string) => void
}> = ({ title, subtitle, buckets, accent = '#f59e0b', onSelectBucket }) => {
  const safeBuckets = buckets ?? []
  const maxCount = Math.max(1, ...safeBuckets.map((b) => b.count))
  const total = safeBuckets.reduce((acc, b) => acc + b.count, 0)

  return (
    <div className="card" style={{ display: 'flex', flexDirection: 'column', gap: 10 }}>
      <div className="card-header" style={{ marginBottom: 0 }}>
        <div>
          <div className="card-title">{title}</div>
          {subtitle && (
            <div style={{ fontSize: 11.5, color: 'var(--text-muted)', marginTop: 2 }}>{subtitle}</div>
          )}
        </div>
        <span className="badge mono">{total.toLocaleString()} keys</span>
      </div>
      <div style={{ display: 'flex', flexDirection: 'column', gap: 8 }}>
        {safeBuckets.length === 0 && (
          <div style={{ fontSize: 12.5, color: 'var(--text-dim)', padding: '12px 0' }}>No records</div>
        )}
        {safeBuckets.slice(0, 8).map((b, i) => {
          const pct = (b.count / maxCount) * 100
          const share = total > 0 ? (b.count / total) * 100 : 0
          const color = PALETTE[i % PALETTE.length] || accent
          return (
            <div
              key={b.label}
              onClick={() => onSelectBucket?.(b.label)}
              style={{
                cursor: onSelectBucket ? 'pointer' : 'default',
                display: 'flex',
                flexDirection: 'column',
                gap: 4,
              }}
            >
              <div style={{ display: 'flex', justifyContent: 'space-between', fontSize: 12 }}>
                <span className="mono" style={{ color: 'var(--text)', fontWeight: 600 }}>
                  {b.label}
                </span>
                <span className="mono" style={{ color: 'var(--text-muted)' }}>
                  {b.count.toLocaleString()}{' '}
                  <span style={{ color: 'var(--text-dim)' }}>({share.toFixed(1)}%)</span>
                </span>
              </div>
              <div
                style={{
                  height: 8,
                  borderRadius: 999,
                  background: 'var(--bg-input)',
                  overflow: 'hidden',
                  border: '1px solid var(--border)',
                }}
              >
                <div
                  style={{
                    width: `${Math.max(b.count > 0 ? 3 : 0, pct)}%`,
                    height: '100%',
                    borderRadius: 999,
                    background: color,
                    transition: 'width 0.25s ease',
                  }}
                />
              </div>
            </div>
          )
        })}
      </div>
    </div>
  )
}

export type ChartKind = 'bar' | 'donut' | 'line' | 'scatter'

interface ResultVisualizerProps {
  result: QueryResult
  chartType: ChartKind
  xField: string
  yField: string
  onChartTypeChange: (t: ChartKind) => void
  onXFieldChange: (f: string) => void
  onYFieldChange: (f: string) => void
}

export const ResultVisualizer: React.FC<ResultVisualizerProps> = ({
  result,
  chartType,
  xField,
  yField,
  onChartTypeChange,
  onXFieldChange,
  onYFieldChange,
}) => {
  const [hoverIdx, setHoverIdx] = useState<number | null>(null)
  const cols: ColumnMeta[] = result.columns ?? []
  const rows = result.rows ?? []

  const xIdx = Math.max(0, cols.findIndex((c) => c.name === xField))
  const numericCols = useMemo(() => cols.filter((c) => c.type === 'number'), [cols])
  const yIdx = useMemo(() => {
    const found = cols.findIndex((c) => c.name === yField)
    if (found >= 0) return found
    if (numericCols.length > 0) return cols.findIndex((c) => c.name === numericCols[0].name)
    return Math.min(1, cols.length - 1)
  }, [cols, yField, numericCols])

  const points = useMemo(() => {
    return rows.slice(0, 60).map((row, idx) => ({
      idx,
      label: row[xIdx] === null || row[xIdx] === undefined ? '(null)' : String(row[xIdx]),
      xNum: toNum(row[xIdx]),
      yNum: toNum(row[yIdx]),
      rawRow: row,
    }))
  }, [rows, xIdx, yIdx])

  if (rows.length === 0 || cols.length === 0) {
    return (
      <div className="card" style={{ padding: 28, textAlign: 'center', color: 'var(--text-muted)' }}>
        Run a query returning rows to visualize results.
      </div>
    )
  }

  return (
    <div className="card" style={{ display: 'flex', flexDirection: 'column', gap: 14 }}>
      {/* Chart Controls */}
      <div className="card-header" style={{ marginBottom: 0, flexWrap: 'wrap' }}>
        <div className="tabs">
          {(['bar', 'donut', 'line', 'scatter'] as ChartKind[]).map((kind) => (
            <button
              key={kind}
              className={`tab-btn ${chartType === kind ? 'active' : ''}`}
              onClick={() => onChartTypeChange(kind)}
            >
              {kind.charAt(0).toUpperCase() + kind.slice(1)}
            </button>
          ))}
        </div>

        <div style={{ display: 'flex', alignItems: 'center', gap: 10, flexWrap: 'wrap' }}>
          <div style={{ display: 'flex', alignItems: 'center', gap: 6, fontSize: 12 }}>
            <span style={{ color: 'var(--text-muted)' }}>X / Label:</span>
            <select
              className="select mono"
              style={{ padding: '4px 8px', fontSize: 12 }}
              value={cols[xIdx]?.name ?? ''}
              onChange={(e) => onXFieldChange(e.target.value)}
            >
              {cols.map((c) => (
                <option key={c.name} value={c.name}>
                  {c.name} ({c.type})
                </option>
              ))}
            </select>
          </div>
          <div style={{ display: 'flex', alignItems: 'center', gap: 6, fontSize: 12 }}>
            <span style={{ color: 'var(--text-muted)' }}>Y / Value:</span>
            <select
              className="select mono"
              style={{ padding: '4px 8px', fontSize: 12 }}
              value={cols[yIdx]?.name ?? ''}
              onChange={(e) => onYFieldChange(e.target.value)}
            >
              {cols.map((c) => (
                <option key={c.name} value={c.name}>
                  {c.name} ({c.type})
                </option>
              ))}
            </select>
          </div>
        </div>
      </div>

      {/* BAR CHART */}
      {chartType === 'bar' && (() => {
        const width = 880
        const height = 270
        const padL = 56
        const padR = 20
        const padT = 18
        const padB = 54
        const plotW = width - padL - padR
        const plotH = height - padT - padB
        const maxY = Math.max(1, ...points.map((p) => p.yNum))
        const barSlot = plotW / Math.max(1, points.length)
        const barW = Math.max(8, Math.min(48, barSlot * 0.68))

        return (
          <svg viewBox={`0 0 ${width} ${height}`} style={{ width: '100%', height: 270, display: 'block' }}>
            {[0, 0.25, 0.5, 0.75, 1].map((frac) => {
              const y = padT + plotH * (1 - frac)
              return (
                <g key={frac}>
                  <line x1={padL} x2={padL + plotW} y1={y} y2={y} stroke="#1f2937" strokeDasharray="3 3" />
                  <text x={padL - 8} y={y + 4} textAnchor="end" fontSize="10.5" fill="#64748b" fontFamily="var(--mono)">
                    {fmtNum(maxY * frac)}
                  </text>
                </g>
              )
            })}
            {points.map((pt, i) => {
              const bh = Math.max(2, (Math.max(0, pt.yNum) / maxY) * plotH)
              const x = padL + i * barSlot + (barSlot - barW) / 2
              const y = padT + plotH - bh
              const hovered = hoverIdx === i
              const color = PALETTE[i % PALETTE.length]
              const shortLabel = pt.label.length > 14 ? pt.label.slice(0, 12) + '…' : pt.label
              return (
                <g
                  key={i}
                  onMouseEnter={() => setHoverIdx(i)}
                  onMouseLeave={() => setHoverIdx(null)}
                  style={{ cursor: 'pointer' }}
                >
                  <rect
                    x={x}
                    y={y}
                    width={barW}
                    height={bh}
                    rx={4}
                    fill={color}
                    opacity={hoverIdx === null || hovered ? 0.92 : 0.45}
                  />
                  {(hovered || points.length <= 16) && (
                    <text
                      x={x + barW / 2}
                      y={y - 5}
                      textAnchor="middle"
                      fontSize="10.5"
                      fontWeight="700"
                      fill="#e2e8f0"
                      fontFamily="var(--mono)"
                    >
                      {fmtNum(pt.yNum)}
                    </text>
                  )}
                  <text
                    x={x + barW / 2}
                    y={padT + plotH + 16}
                    textAnchor={points.length > 8 ? 'end' : 'middle'}
                    transform={points.length > 8 ? `rotate(-28 ${x + barW / 2} ${padT + plotH + 16})` : undefined}
                    fontSize="10.5"
                    fill={hovered ? '#f8fafc' : '#94a3b8'}
                    fontFamily="var(--mono)"
                  >
                    {shortLabel}
                  </text>
                </g>
              )
            })}
          </svg>
        )
      })()}

      {/* DONUT CHART */}
      {chartType === 'donut' && (() => {
        const slices = points.filter((p) => p.yNum > 0).slice(0, 12)
        const total = slices.reduce((acc, s) => acc + s.yNum, 0) || 1
        const r = 82
        const cx = 120
        const cy = 120
        const circumference = 2 * Math.PI * r
        let offset = 0

        return (
          <div style={{ display: 'flex', alignItems: 'center', gap: 28, flexWrap: 'wrap', padding: '6px 12px' }}>
            <svg viewBox="0 0 240 240" style={{ width: 230, height: 230, flexShrink: 0 }}>
              {slices.map((s, i) => {
                const frac = s.yNum / total
                const dash = frac * circumference
                const strokeDashoffset = -offset
                offset += dash
                const hovered = hoverIdx === i
                return (
                  <circle
                    key={i}
                    cx={cx}
                    cy={cy}
                    r={r}
                    fill="none"
                    stroke={PALETTE[i % PALETTE.length]}
                    strokeWidth={hovered ? 32 : 26}
                    strokeDasharray={`${dash} ${circumference - dash}`}
                    strokeDashoffset={strokeDashoffset}
                    transform={`rotate(-90 ${cx} ${cy})`}
                    style={{ cursor: 'pointer', transition: 'stroke-width 0.15s ease' }}
                    onMouseEnter={() => setHoverIdx(i)}
                    onMouseLeave={() => setHoverIdx(null)}
                  />
                )
              })}
              <text x={cx} y={cy - 4} textAnchor="middle" fontSize="22" fontWeight="800" fill="#f8fafc" fontFamily="var(--mono)">
                {hoverIdx !== null && slices[hoverIdx] ? fmtNum(slices[hoverIdx].yNum) : fmtNum(total)}
              </text>
              <text x={cx} y={cy + 16} textAnchor="middle" fontSize="11" fill="#94a3b8" fontFamily="var(--mono)">
                {hoverIdx !== null && slices[hoverIdx]
                  ? slices[hoverIdx].label.slice(0, 14)
                  : `total ${cols[yIdx]?.name ?? ''}`}
              </text>
            </svg>

            <div style={{ flex: 1, minWidth: 220, display: 'grid', gridTemplateColumns: 'repeat(auto-fill, minmax(190px, 1fr))', gap: 8 }}>
              {slices.map((s, i) => {
                const share = (s.yNum / total) * 100
                return (
                  <div
                    key={i}
                    onMouseEnter={() => setHoverIdx(i)}
                    onMouseLeave={() => setHoverIdx(null)}
                    style={{
                      display: 'flex',
                      alignItems: 'center',
                      justifyContent: 'space-between',
                      padding: '7px 10px',
                      borderRadius: 7,
                      background: hoverIdx === i ? 'var(--bg-card-hover)' : 'var(--bg-elev)',
                      border: '1px solid var(--border)',
                      cursor: 'pointer',
                    }}
                  >
                    <div style={{ display: 'flex', alignItems: 'center', gap: 8, overflow: 'hidden' }}>
                      <span
                        style={{
                          width: 10,
                          height: 10,
                          borderRadius: 3,
                          background: PALETTE[i % PALETTE.length],
                          flexShrink: 0,
                        }}
                      />
                      <span className="mono" style={{ fontSize: 12, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
                        {s.label}
                      </span>
                    </div>
                    <span className="mono" style={{ fontSize: 12, color: 'var(--text-muted)', marginLeft: 8 }}>
                      {fmtNum(s.yNum)} ({share.toFixed(1)}%)
                    </span>
                  </div>
                )
              })}
            </div>
          </div>
        )
      })()}

      {/* LINE / AREA CHART */}
      {chartType === 'line' && (() => {
        const width = 880
        const height = 250
        const padL = 56
        const padR = 20
        const padT = 18
        const padB = 40
        const plotW = width - padL - padR
        const plotH = height - padT - padB
        const maxY = Math.max(1, ...points.map((p) => p.yNum))
        const minY = Math.min(0, ...points.map((p) => p.yNum))
        const xOf = (i: number) =>
          points.length <= 1 ? padL + plotW / 2 : padL + (i / (points.length - 1)) * plotW
        const yOf = (v: number) =>
          padT + plotH - ((v - minY) / Math.max(1e-9, maxY - minY)) * plotH
        const linePath = points.map((p, i) => `${i === 0 ? 'M' : 'L'} ${xOf(i).toFixed(1)} ${yOf(p.yNum).toFixed(1)}`).join(' ')
        const areaPath =
          points.length > 1
            ? `${linePath} L ${xOf(points.length - 1).toFixed(1)} ${(padT + plotH).toFixed(1)} L ${xOf(0).toFixed(1)} ${(padT + plotH).toFixed(1)} Z`
            : ''

        return (
          <svg viewBox={`0 0 ${width} ${height}`} style={{ width: '100%', height: 250, display: 'block' }}>
            <defs>
              <linearGradient id="queryLineGrad" x1="0" y1="0" x2="0" y2="1">
                <stop offset="0%" stopColor="#38bdf8" stopOpacity="0.3" />
                <stop offset="100%" stopColor="#38bdf8" stopOpacity="0.01" />
              </linearGradient>
            </defs>
            {[0, 0.5, 1].map((frac) => {
              const y = padT + plotH * (1 - frac)
              const tick = minY + (maxY - minY) * frac
              return (
                <g key={frac}>
                  <line x1={padL} x2={padL + plotW} y1={y} y2={y} stroke="#1f2937" strokeDasharray="3 3" />
                  <text x={padL - 8} y={y + 4} textAnchor="end" fontSize="10.5" fill="#64748b" fontFamily="var(--mono)">
                    {fmtNum(tick)}
                  </text>
                </g>
              )
            })}
            {areaPath && <path d={areaPath} fill="url(#queryLineGrad)" />}
            <path d={linePath} fill="none" stroke="#38bdf8" strokeWidth="2.2" strokeLinejoin="round" />
            {points.map((pt, i) => (
              <g key={i} onMouseEnter={() => setHoverIdx(i)} onMouseLeave={() => setHoverIdx(null)}>
                <circle
                  cx={xOf(i)}
                  cy={yOf(pt.yNum)}
                  r={hoverIdx === i ? 5.5 : 3.5}
                  fill="#38bdf8"
                  stroke="#090d14"
                  strokeWidth="1.5"
                />
                {hoverIdx === i && (
                  <text
                    x={xOf(i)}
                    y={yOf(pt.yNum) - 10}
                    textAnchor="middle"
                    fontSize="11"
                    fontWeight="700"
                    fill="#f8fafc"
                    fontFamily="var(--mono)"
                  >
                    {pt.label}: {fmtNum(pt.yNum)}
                  </text>
                )}
              </g>
            ))}
          </svg>
        )
      })()}

      {/* SCATTER PLOT */}
      {chartType === 'scatter' && (() => {
        const width = 880
        const height = 250
        const padL = 56
        const padR = 24
        const padT = 18
        const padB = 36
        const plotW = width - padL - padR
        const plotH = height - padT - padB
        const xs = points.map((p) => p.xNum)
        const ys = points.map((p) => p.yNum)
        const minX = Math.min(...xs, 0)
        const maxX = Math.max(...xs, minX + 1)
        const minY = Math.min(...ys, 0)
        const maxY = Math.max(...ys, minY + 1)
        const xOf = (v: number) => padL + ((v - minX) / Math.max(1e-9, maxX - minX)) * plotW
        const yOf = (v: number) => padT + plotH - ((v - minY) / Math.max(1e-9, maxY - minY)) * plotH

        return (
          <svg viewBox={`0 0 ${width} ${height}`} style={{ width: '100%', height: 250, display: 'block' }}>
            {[0, 0.5, 1].map((frac) => {
              const y = padT + plotH * (1 - frac)
              const x = padL + plotW * frac
              return (
                <g key={frac}>
                  <line x1={padL} x2={padL + plotW} y1={y} y2={y} stroke="#1f2937" strokeDasharray="3 3" />
                  <text x={padL - 8} y={y + 4} textAnchor="end" fontSize="10.5" fill="#64748b" fontFamily="var(--mono)">
                    {fmtNum(minY + (maxY - minY) * frac)}
                  </text>
                  <text x={x} y={padT + plotH + 18} textAnchor="middle" fontSize="10.5" fill="#64748b" fontFamily="var(--mono)">
                    {fmtNum(minX + (maxX - minX) * frac)}
                  </text>
                </g>
              )
            })}
            {points.map((pt, i) => (
              <g key={i} onMouseEnter={() => setHoverIdx(i)} onMouseLeave={() => setHoverIdx(null)}>
                <circle
                  cx={xOf(pt.xNum)}
                  cy={yOf(pt.yNum)}
                  r={hoverIdx === i ? 6.5 : 4.5}
                  fill="#a78bfa"
                  fillOpacity={0.85}
                  stroke="#090d14"
                  strokeWidth="1.5"
                />
                {hoverIdx === i && (
                  <text
                    x={xOf(pt.xNum)}
                    y={yOf(pt.yNum) - 10}
                    textAnchor="middle"
                    fontSize="11"
                    fontWeight="700"
                    fill="#f8fafc"
                    fontFamily="var(--mono)"
                  >
                    ({fmtNum(pt.xNum)}, {fmtNum(pt.yNum)})
                  </text>
                )}
              </g>
            ))}
          </svg>
        )
      })()}
    </div>
  )
}
