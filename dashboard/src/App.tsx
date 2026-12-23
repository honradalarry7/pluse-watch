import { useMemo, useState } from 'react'
import { DEMO, useAlerts } from './useAlerts'
import { Alert, Incident } from './types'
import { geoEquirectangular, geoPath } from 'd3-geo'
import { feature } from 'topojson-client'
import land from 'world-atlas/land-110m.json'

const SEV_COLOR: Record<string, string> = { critical: '#e5484d', high: '#f76b15', medium: '#ffb224', low: '#46a758' }
const ICON: Record<string, string> = { earthquake: '🌐', fire: '🔥', flood: '🌊', violence: '🚨', outage: '⚡', accident: '🚧' }

function ago(ts: number) {
  const s = Math.max(0, Math.round((Date.now() - ts) / 1000))
  return s < 60 ? `${s}s ago` : `${Math.round(s / 60)}m ago`
}

const projection = geoEquirectangular().fitSize([720, 360], { type: 'Sphere' } as any)
const toPath = geoPath(projection)
const LAND = toPath(feature(land as any, (land as any).objects.land) as any) || ''

function WorldMap({ incidents }: { incidents: Incident[] }) {
  return (
    <svg viewBox="0 0 720 360" className="map" role="img" aria-label="Incident map">
      <path d={LAND} className="land" />
      {incidents.map(i => {
        const [x, y] = projection([i.lon, i.lat]) || [0, 0]
        return (
          <g key={i.id} transform={`translate(${x},${y})`}>
            <circle r={4 + Math.min(18, Math.sqrt(i.count) * 3)} fill={SEV_COLOR[i.severity]} opacity={0.35} className="pulse" />
            <circle r={3.5} fill={SEV_COLOR[i.severity]} />
            <title>{`${i.category} · ${i.city} · ${i.count} reports`}</title>
          </g>
        )
      })}
    </svg>
  )
}

function AlertRow({ a }: { a: Alert }) {
  return (
    <li className="alert">
      <span className="sev" style={{ background: SEV_COLOR[a.severity] }}>{a.severity}</span>
      <div className="body">
        <div className="text">{ICON[a.category]} {a.text}</div>
        <div className="meta">
          {a.category} · {a.city} · {a.source} · score {a.eventScore.toFixed(2)}
          {a.modelsAgree ? ' · models agree' : ' · models split'} · → {a.channel} · {a.routedAt - a.ingestedAt} ms
        </div>
      </div>
    </li>
  )
}

export default function App() {
  const { alerts, incidents, connected } = useAlerts()
  const [filter, setFilter] = useState('all')
  const shown = useMemo(() => alerts.filter(a => filter === 'all' || a.category === filter), [alerts, filter])
  const latency = useMemo(() => {
    const xs = alerts.slice(0, 100).map(a => a.routedAt - a.ingestedAt).sort((a, b) => a - b)
    return xs.length ? { p50: xs[Math.floor(xs.length * 0.5)], p95: xs[Math.floor(xs.length * 0.95)] } : null
  }, [alerts])
  const counts = useMemo(() => {
    const c: Record<string, number> = {}
    alerts.forEach(a => { c[a.category] = (c[a.category] || 0) + 1 })
    return c
  }, [alerts])

  return (
    <div className="app">
      <header>
        <h1>PulseWatch <small>real-time event intelligence</small></h1>
        <div className="status">
          {DEMO && <span className="badge demo">demo mode · simulated stream</span>}
          <span className={`badge ${connected ? 'ok' : 'down'}`}>{connected ? 'live' : 'disconnected'}</span>
        </div>
      </header>

      <section className="kpis">
        <div><b>{alerts.length}</b><span>alerts (buffer)</span></div>
        <div><b>{incidents.length}</b><span>active incidents</span></div>
        <div><b>{incidents.filter(i => i.severity === 'critical').length}</b><span>critical</span></div>
        <div><b>{latency ? `${latency.p50} / ${latency.p95}` : '–'}</b><span>p50 / p95 ingest→alert ms</span></div>
      </section>

      <div className="grid2">
        <section className="panel">
          <h2>Incident map</h2>
          <WorldMap incidents={incidents} />
          <h2>Active incidents</h2>
          <ul className="incidents">
            {incidents.slice(0, 10).map(i => (
              <li key={i.id}>
                <span className="dot" style={{ background: SEV_COLOR[i.severity] }} />
                {ICON[i.category]} <b>{i.category}</b> in {i.city}
                <span className="right">{i.count} reports · {ago(i.firstSeen)}</span>
              </li>
            ))}
            {!incidents.length && <li className="empty">Waiting for events…</li>}
          </ul>
        </section>

        <section className="panel">
          <h2>Live alert feed</h2>
          <div className="filters">
            {['all', ...Object.keys(ICON)].map(c => (
              <button key={c} className={filter === c ? 'on' : ''} onClick={() => setFilter(c)}>
                {c}{c !== 'all' && counts[c] ? ` (${counts[c]})` : ''}
              </button>
            ))}
          </div>
          <ul className="feed">{shown.slice(0, 60).map(a => <AlertRow key={a.id} a={a} />)}</ul>
        </section>
      </div>
    </div>
  )
}
