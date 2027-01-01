import React, { useMemo, useState } from 'react'

export interface ChartSeries {
  label: string
  color: string
  values: number[]
}

interface SparkChartProps {
  title: string
  subtitle?: string
  unit?: string
  timestamps: number[]
  series: ChartSeries[]
  minZero?: boolean
  maxFixed?: number
}

export const SparkChart: React.FC<SparkChartProps> = ({
  title,
  subtitle,
  unit = '',
  timestamps,
  series,
  minZero = true,
  maxFixed,
}) => {
  const [hoverIdx, setHoverIdx] = useState<number | null>(null)
  const width = 520
  const height = 148
  const padL = 42
  const padR = 12
  const padT = 12
  const padB = 22
  const plotW = width - padL - padR
  const plotH = height - padT - padB

  const count = Math.max(
    timestamps.length,
    ...series.map((s) => s.values.length),
    0,
  )

  const { minVal, maxVal } = useMemo(() => {
    let mn = minZero ? 0 : Infinity
    let mx = maxFixed ?? 0
    for (const s of series) {
      for (const v of s.values) {
        if (v < mn) mn = v
        if (v > mx) mx = v
      }
    }
    if (!Number.isFinite(mn)) mn = 0
    if (mx <= mn) mx = mn + 1
    if (maxFixed !== undefined && mx < maxFixed) mx = maxFixed
    return { minVal: mn, maxVal: mx }
  }, [series, minZero, maxFixed])

  const xOf = (i: number) =>
    count <= 1 ? padL + plotW : padL + (i / (count - 1)) * plotW
  const yOf = (v: number) =>
    padT + plotH - ((v - minVal) / (maxVal - minVal)) * plotH

  const fmtVal = (v: number) => {
    if (v >= 1_000_000) return `${(v / 1_000_000).toFixed(1)}M`
    if (v >= 10_000) return `${(v / 1_000).toFixed(1)}k`
    if (Number.isInteger(v)) return v.toLocaleString()
    return v.toFixed(1)
  }

  const activeIdx = hoverIdx !== null && hoverIdx < count ? hoverIdx : count - 1

  return (
    <div className="card" style={{ padding: '14px 16px' }}>
      <div className="card-header" style={{ marginBottom: 8 }}>
        <div>
          <div className="card-title">{title}</div>
          {subtitle && (
            <div style={{ fontSize: 11.5, color: 'var(--text-muted)', marginTop: 2 }}>
              {subtitle}
            </div>
          )}
        </div>
        <div style={{ display: 'flex', gap: 12, alignItems: 'center' }}>
          {series.map((s) => {
            const val = activeIdx >= 0 && activeIdx < s.values.length ? s.values[activeIdx] : 0
            return (
              <div key={s.label} style={{ textAlign: 'right' }}>
                <div style={{ fontSize: 10.5, color: 'var(--text-muted)', display: 'flex', alignItems: 'center', gap: 5, justifyContent: 'flex-end' }}>
                  <span style={{ width: 8, height: 8, borderRadius: 2, background: s.color, display: 'inline-block' }} />
                  {s.label}
                </div>
                <div className="mono" style={{ fontSize: 15, fontWeight: 700, color: s.color }}>
                  {fmtVal(val)}
                  {unit ? <span style={{ fontSize: 11, fontWeight: 500, marginLeft: 2 }}>{unit}</span> : null}
                </div>
              </div>
            )
          })}
        </div>
      </div>

      <svg
        viewBox={`0 0 ${width} ${height}`}
        style={{ width: '100%', height: 148, display: 'block', userSelect: 'none' }}
        onMouseLeave={() => setHoverIdx(null)}
        onMouseMove={(e) => {
          if (count <= 1) return
          const rect = e.currentTarget.getBoundingClientRect()
          const relX = ((e.clientX - rect.left) / rect.width) * width
          const clamped = Math.max(padL, Math.min(padL + plotW, relX))
          const idx = Math.round(((clamped - padL) / plotW) * (count - 1))
          setHoverIdx(idx)
        }}
      >
        <defs>
          {series.map((s, si) => (
            <linearGradient key={si} id={`grad-${title.replace(/\W+/g, '')}-${si}`} x1="0" y1="0" x2="0" y2="1">
              <stop offset="0%" stopColor={s.color} stopOpacity="0.28" />
              <stop offset="100%" stopColor={s.color} stopOpacity="0.01" />
            </linearGradient>
          ))}
        </defs>

        {[0, 0.5, 1].map((frac) => {
          const y = padT + plotH * (1 - frac)
          const tickVal = minVal + (maxVal - minVal) * frac
          return (
            <g key={frac}>
              <line x1={padL} x2={padL + plotW} y1={y} y2={y} stroke="#1f2937" strokeDasharray="3 3" />
              <text x={padL - 6} y={y + 4} textAnchor="end" fontSize="10" fill="#64748b" fontFamily="var(--mono)">
                {fmtVal(tickVal)}
              </text>
            </g>
          )
        })}

        {count === 0 && (
          <text x={padL + plotW / 2} y={padT + plotH / 2} textAnchor="middle" fontSize="12" fill="#64748b">
            Waiting for telemetry samples...
          </text>
        )}

        {count > 0 &&
          series.map((s, si) => {
            if (s.values.length === 0) return null
            const pts = s.values.map((v, i) => `${xOf(i).toFixed(1)},${yOf(v).toFixed(1)}`)
            const linePath = `M ${pts.join(' L ')}`
            const areaPath = `${linePath} L ${xOf(s.values.length - 1).toFixed(1)},${(padT + plotH).toFixed(1)} L ${xOf(0).toFixed(1)},${(padT + plotH).toFixed(1)} Z`
            return (
              <g key={s.label}>
                {s.values.length > 1 && (
                  <path d={areaPath} fill={`url(#grad-${title.replace(/\W+/g, '')}-${si})`} />
                )}
                <path d={linePath} fill="none" stroke={s.color} strokeWidth="2" strokeLinejoin="round" />
                {activeIdx >= 0 && activeIdx < s.values.length && (
                  <circle
                    cx={xOf(activeIdx)}
                    cy={yOf(s.values[activeIdx])}
                    r="3.5"
                    fill={s.color}
                    stroke="#090d14"
                    strokeWidth="1.5"
                  />
                )}
              </g>
            )
          })}

        {hoverIdx !== null && hoverIdx < count && (
          <line
            x1={xOf(hoverIdx)}
            x2={xOf(hoverIdx)}
            y1={padT}
            y2={padT + plotH}
            stroke="#475569"
            strokeDasharray="2 2"
          />
        )}

        {timestamps.length > 1 && (
          <>
            <text x={padL} y={height - 4} fontSize="10" fill="#64748b" fontFamily="var(--mono)">
              {new Date(timestamps[0]).toLocaleTimeString()}
            </text>
            <text x={padL + plotW} y={height - 4} textAnchor="end" fontSize="10" fill="#64748b" fontFamily="var(--mono)">
              {new Date(timestamps[timestamps.length - 1]).toLocaleTimeString()}
            </text>
          </>
        )}
      </svg>
    </div>
  )
}
