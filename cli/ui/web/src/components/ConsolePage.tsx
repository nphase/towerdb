import React, { useEffect, useMemo, useRef, useState } from 'react'
import { CornerDownLeft, Terminal, Trash2 } from 'lucide-react'
import { api } from '../api'
import type { CommandSpec, ExecResponse } from '../types'

interface ConsolePageProps {
  endpoint: string
  defaultClusterRouting: boolean
}

interface LogEntry {
  id: number
  ts: string
  command: string
  res: ExecResponse
}

const PRESETS = [
  'PING',
  'DBSIZE',
  'SET profiles:42 active EX 120',
  'GETMETA profiles:42',
  'INCRLIMIT caps:user42 1 5 EX 3600',
  'CAS profiles:42 0 {"tier":"gold"} EX 600',
  'TOUCHTTL profiles:42 EX 300',
  'CLUSTER INFO',
  'G0.TOPOLOGY',
]

export const ConsolePage: React.FC<ConsolePageProps> = ({ endpoint, defaultClusterRouting }) => {
  const [commands, setCommands] = useState<CommandSpec[]>([])
  const [input, setInput] = useState('')
  const [entries, setEntries] = useState<LogEntry[]>([])
  const [cmdHistory, setCmdHistory] = useState<string[]>([])
  const [histCursor, setHistCursor] = useState<number>(-1)
  const [clusterRoute, setClusterRoute] = useState<boolean>(defaultClusterRouting)
  const [readOnly, setReadOnly] = useState<boolean>(false)
  const [viewMode, setViewMode] = useState<'cli' | 'json'>('cli')
  const [running, setRunning] = useState(false)
  const [showSuggest, setShowSuggest] = useState(false)
  const [activeSuggest, setActiveSuggest] = useState(0)

  const logEndRef = useRef<HTMLDivElement>(null)
  const inputRef = useRef<HTMLInputElement>(null)
  const nextId = useRef(1)

  useEffect(() => {
    api.commands().then((d) => setCommands(d.commands)).catch(() => {})
  }, [])

  useEffect(() => {
    setClusterRoute(defaultClusterRouting)
  }, [defaultClusterRouting])

  useEffect(() => {
    logEndRef.current?.scrollIntoView({ behavior: 'smooth' })
  }, [entries])

  const suggestions = useMemo(() => {
    const trimmed = input.trimStart()
    if (!trimmed) return []
    const upper = trimmed.toUpperCase()
    const firstWord = upper.split(/\s+/)[0]
    return commands
      .filter((c) => {
        const n = c.name.toUpperCase()
        return n.startsWith(upper) || n.startsWith(firstWord) || n.includes(upper)
      })
      .slice(0, 8)
  }, [input, commands])

  const activeHint = useMemo(() => {
    const trimmed = input.trimStart().toUpperCase()
    if (!trimmed) return null
    const tokens = trimmed.split(/\s+/)
    const two = tokens.length >= 2 ? `${tokens[0]} ${tokens[1]}` : ''
    return (
      commands.find((c) => c.name.toUpperCase() === two) ??
      commands.find((c) => c.name.toUpperCase() === tokens[0]) ??
      null
    )
  }, [input, commands])

  const execute = async (rawCmd?: string) => {
    const cmd = (rawCmd ?? input).trim()
    if (!cmd || running) return
    setRunning(true)
    setShowSuggest(false)
    try {
      const res = await api.exec({
        command: cmd,
        cluster_routing: clusterRoute,
        read_only: readOnly,
      })
      setEntries((prev) => [
        ...prev,
        {
          id: nextId.current++,
          ts: new Date().toLocaleTimeString(),
          command: cmd,
          res,
        },
      ])
      setCmdHistory((prev) => [cmd, ...prev.filter((h) => h !== cmd)].slice(0, 100))
      setHistCursor(-1)
      if (!rawCmd) setInput('')
    } catch (err) {
      setEntries((prev) => [
        ...prev,
        {
          id: nextId.current++,
          ts: new Date().toLocaleTimeString(),
          command: cmd,
          res: { ok: false, error: err instanceof Error ? err.message : String(err) },
        },
      ])
    } finally {
      setRunning(false)
      inputRef.current?.focus()
    }
  }

  const acceptSuggestion = (spec: CommandSpec) => {
    setInput(spec.name + ' ')
    setShowSuggest(false)
    setActiveSuggest(0)
    inputRef.current?.focus()
  }

  const onKeyDown = (e: React.KeyboardEvent<HTMLInputElement>) => {
    if (showSuggest && suggestions.length > 0) {
      if (e.key === 'Tab') {
        e.preventDefault()
        acceptSuggestion(suggestions[activeSuggest] ?? suggestions[0])
        return
      }
      if (e.key === 'ArrowDown') {
        e.preventDefault()
        setActiveSuggest((i) => (i + 1) % suggestions.length)
        return
      }
      if (e.key === 'ArrowUp') {
        e.preventDefault()
        setActiveSuggest((i) => (i - 1 + suggestions.length) % suggestions.length)
        return
      }
      if (e.key === 'Escape') {
        setShowSuggest(false)
        return
      }
    }

    if (e.key === 'Enter') {
      e.preventDefault()
      execute()
      return
    }
    if (e.key === 'ArrowUp' && cmdHistory.length > 0) {
      e.preventDefault()
      const next = Math.min(histCursor + 1, cmdHistory.length - 1)
      setHistCursor(next)
      setInput(cmdHistory[next])
      setShowSuggest(false)
    }
    if (e.key === 'ArrowDown') {
      e.preventDefault()
      if (histCursor <= 0) {
        setHistCursor(-1)
        setInput('')
      } else {
        const next = histCursor - 1
        setHistCursor(next)
        setInput(cmdHistory[next])
      }
    }
  }

  return (
    <div className="page-stack">
      <div className="section-header">
        <div>
          <h1 className="section-title">Interactive RESP Console</h1>
          <p className="section-sub">
            Execute Redis, AdTech (<span className="mono">GETMETA</span>, <span className="mono">CAS</span>,{' '}
            <span className="mono">INCRLIMIT</span>, <span className="mono">TOUCHTTL</span>), <span className="mono">G0.*</span>, and{' '}
            <span className="mono">TOWER.*</span> commands with autocomplete and cluster routing
          </p>
        </div>
        <div style={{ display: 'flex', alignItems: 'center', gap: 10, flexWrap: 'wrap' }}>
          <label style={{ display: 'inline-flex', alignItems: 'center', gap: 6, fontSize: 12.5, cursor: 'pointer' }}>
            <input type="checkbox" checked={clusterRoute} onChange={(e) => setClusterRoute(e.target.checked)} />
            Auto-follow -MOVED/-ASK
          </label>
          <label style={{ display: 'inline-flex', alignItems: 'center', gap: 6, fontSize: 12.5, cursor: 'pointer' }}>
            <input type="checkbox" checked={readOnly} onChange={(e) => setReadOnly(e.target.checked)} />
            READONLY
          </label>
          <div className="tabs">
            <button className={`tab-btn ${viewMode === 'cli' ? 'active' : ''}`} onClick={() => setViewMode('cli')}>
              CLI
            </button>
            <button className={`tab-btn ${viewMode === 'json' ? 'active' : ''}`} onClick={() => setViewMode('json')}>
              JSON
            </button>
          </div>
          <button className="btn btn-sm" onClick={() => setEntries([])} disabled={entries.length === 0}>
            <Trash2 size={13} /> Clear
          </button>
        </div>
      </div>

      <div className="console-shell">
        <div className="chip-row">
          {PRESETS.map((p) => (
            <button
              key={p}
              className="chip"
              onClick={() => {
                setInput(p)
                inputRef.current?.focus()
              }}
            >
              {p}
            </button>
          ))}
        </div>

        <div className="console-log">
          {entries.length === 0 && (
            <div style={{ color: 'var(--text-dim)', fontSize: 13, margin: 'auto', textAlign: 'center', maxWidth: 480 }}>
              <Terminal size={28} style={{ opacity: 0.5, marginBottom: 8 }} />
              <div>Ready on <span className="mono">{endpoint}</span>.</div>
              <div style={{ marginTop: 4 }}>
                Type any RESP command below, press <span className="mono">Tab</span> to autocomplete, or click a preset chip above.
              </div>
            </div>
          )}

          {entries.map((entry) => {
            const ann = entry.res.annotation as Record<string, unknown> | undefined
            return (
              <div key={entry.id} className="console-entry">
                <div className="console-cmd">
                  <div className="mono" style={{ fontSize: 12.5 }}>
                    <span style={{ color: '#f59e0b', marginRight: 8 }}>&gt;</span>
                    <span style={{ color: '#f8fafc', fontWeight: 600 }}>{entry.command}</span>
                  </div>
                  <div style={{ display: 'flex', gap: 6, alignItems: 'center' }}>
                    {entry.res.redirected && (
                      <span className="badge sky">{entry.res.redirect}</span>
                    )}
                    {entry.res.latency_ms !== undefined && (
                      <span className="badge">{entry.res.latency_ms.toFixed(2)} ms</span>
                    )}
                    <span className="mono" style={{ fontSize: 11, color: 'var(--text-dim)' }}>{entry.ts}</span>
                  </div>
                </div>

                {entry.res.error ? (
                  <pre className="console-output err">{entry.res.error}</pre>
                ) : (
                  <pre className={`console-output ${entry.res.ok ? '' : 'err'}`}>
                    {viewMode === 'json'
                      ? JSON.stringify(entry.res.native, null, 2)
                      : entry.res.formatted}
                  </pre>
                )}

                {ann && (
                  <div style={{ display: 'flex', gap: 6, flexWrap: 'wrap', marginTop: 6 }}>
                    {ann.type === 'GETMETA' && (
                      <>
                        <span className="badge violet">GETMETA</span>
                        <span className="badge">version: {String(ann.version)}</span>
                        <span className="badge">pttl: {String(ann.pttl_ms)} ms</span>
                        <span className="badge">size: {String(ann.value_bytes)} B</span>
                      </>
                    )}
                    {ann.type === 'INCRLIMIT' && (
                      <>
                        <span className={`badge ${ann.allowed ? 'emerald' : 'rose'}`}>
                          {ann.allowed ? 'ALLOWED' : 'RATE LIMITED'}
                        </span>
                        <span className="badge">value: {String(ann.new_value)}</span>
                        <span className="badge">remaining: {String(ann.remaining)}</span>
                      </>
                    )}
                    {ann.type === 'CAS' && (
                      <>
                        <span className={`badge ${ann.swapped ? 'emerald' : 'rose'}`}>
                          {ann.swapped ? 'SWAPPED' : 'VERSION MISMATCH'}
                        </span>
                        <span className="badge">version: {String(ann.version)}</span>
                      </>
                    )}
                  </div>
                )}
              </div>
            )
          })}
          <div ref={logEndRef} />
        </div>

        {/* Input bar with autocomplete */}
        <div style={{ position: 'relative' }}>
          {showSuggest && suggestions.length > 0 && (
            <div className="autocomplete-box">
              {suggestions.map((spec, idx) => (
                <button
                  key={spec.name}
                  className={`autocomplete-item ${idx === activeSuggest ? 'active' : ''}`}
                  onMouseDown={(e) => {
                    e.preventDefault()
                    acceptSuggestion(spec)
                  }}
                >
                  <div>
                    <span className="mono" style={{ fontWeight: 700, color: '#fbbf24' }}>{spec.name}</span>
                    <span className="mono" style={{ marginLeft: 10, fontSize: 11.5, color: 'var(--text-muted)' }}>
                      {spec.syntax}
                    </span>
                  </div>
                  <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
                    <span style={{ fontSize: 11.5, color: 'var(--text-dim)' }}>{spec.description}</span>
                    <span className="badge">{spec.category}</span>
                  </div>
                </button>
              ))}
            </div>
          )}

          <div
            style={{
              display: 'flex',
              alignItems: 'center',
              gap: 8,
              background: 'var(--bg-input)',
              border: '1px solid var(--border-strong)',
              borderRadius: 9,
              padding: '6px 8px 6px 12px',
            }}
          >
            <span className="mono" style={{ color: '#f59e0b', fontWeight: 700 }}>&gt;</span>
            <input
              ref={inputRef}
              className="mono"
              style={{
                flex: 1,
                border: 'none',
                outline: 'none',
                background: 'transparent',
                color: 'var(--text)',
                fontSize: 13.5,
              }}
              placeholder="Type a RESP command (e.g. GETMETA profiles:42)..."
              value={input}
              onChange={(e) => {
                setInput(e.target.value)
                setShowSuggest(true)
                setActiveSuggest(0)
              }}
              onFocus={() => input.trim() && setShowSuggest(true)}
              onBlur={() => setTimeout(() => setShowSuggest(false), 120)}
              onKeyDown={onKeyDown}
            />
            <button className="btn btn-primary btn-sm" onClick={() => execute()} disabled={running || !input.trim()}>
              <CornerDownLeft size={13} />
              Run
            </button>
          </div>

          {activeHint && (
            <div style={{ marginTop: 6, fontSize: 12, color: 'var(--text-muted)', display: 'flex', gap: 10 }}>
              <span className="mono" style={{ color: '#fbbf24' }}>{activeHint.syntax}</span>
              <span>— {activeHint.description}</span>
            </div>
          )}
        </div>
      </div>
    </div>
  )
}
