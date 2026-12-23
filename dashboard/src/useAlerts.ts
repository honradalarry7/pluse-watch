import { useEffect, useRef, useState } from 'react'
import { demoIncidents, nextDemoAlert } from './demo'
import { Alert, Incident } from './types'

const API = import.meta.env.VITE_API_URL ?? ''  // same-origin: nginx (or the Vite dev proxy) forwards /api
export const DEMO = import.meta.env.VITE_DEMO === 'true'
const MAX_ALERTS = 200
const ORDER = ['low', 'medium', 'high', 'critical']

export function useAlerts() {
  const [alerts, setAlerts] = useState<Alert[]>([])
  const [incidents, setIncidents] = useState<Incident[]>([])
  const [connected, setConnected] = useState(false)
  const buffer = useRef<Alert[]>([])

  useEffect(() => {
    let cleanup: () => void
    if (DEMO) {
      setConnected(true)
      const t = setInterval(() => buffer.current.push(nextDemoAlert()), 450)
      cleanup = () => clearInterval(t)
    } else {
      fetch(`${API}/api/alerts`).then(r => r.json()).then(setAlerts).catch(() => undefined)
      const es = new EventSource(`${API}/api/alerts/stream`)
      es.onopen = () => setConnected(true)
      es.onerror = () => setConnected(false)
      es.addEventListener('alert', e => buffer.current.push(JSON.parse((e as MessageEvent).data)))
      cleanup = () => es.close()
    }
    // Flush buffered alerts and refresh incidents on a fixed tick so bursts don't re-render per message.
    const flush = setInterval(async () => {
      if (buffer.current.length) {
        const fresh = buffer.current.splice(0).reverse()
        setAlerts(prev => [...fresh, ...prev].slice(0, MAX_ALERTS))
      }
      const list = DEMO ? demoIncidents() : await fetch(`${API}/api/incidents`).then(r => r.json()).catch(() => null)
      if (list) {
        list.sort((a: Incident, b: Incident) => ORDER.indexOf(b.severity) - ORDER.indexOf(a.severity) || b.count - a.count)
        setIncidents(list)
      }
    }, 1000)
    return () => { cleanup(); clearInterval(flush) }
  }, [])

  return { alerts, incidents, connected }
}
