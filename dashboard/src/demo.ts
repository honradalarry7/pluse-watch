// Browser-only simulation used for the public GitHub Pages demo, where no
// Kafka/model backend is running. Mirrors the alert-router's output shape.
import { Alert, Incident, Severity } from './types'

const CITIES: [string, number, number][] = [
  ['Manila', 14.6, 121.0], ['Tokyo', 35.68, 139.69], ['Los Angeles', 34.05, -118.24],
  ['London', 51.5, -0.12], ['Mumbai', 19.07, 72.87], ['Jakarta', -6.2, 106.8],
  ['Mexico City', 19.43, -99.13], ['Istanbul', 41.0, 28.97], ['New York', 40.71, -74.0],
  ['Sydney', -33.86, 151.2], ['Sao Paulo', -23.55, -46.63], ['Lagos', 6.52, 3.38],
]
const TEXT: Record<string, string[]> = {
  earthquake: ['Strong earthquake just shook {c}, buildings swaying', 'Magnitude 6.1 tremor reported near {c}'],
  fire: ['Huge fire at a warehouse in {c}, black smoke everywhere', 'Wildfire spreading fast near {c}, evacuations ordered'],
  flood: ['Streets completely flooded in {c} after heavy rain', 'Flash flood warning for {c}, water rising quickly'],
  violence: ['Shots fired near the central station in {c}, police everywhere', 'Reports of an explosion in {c}, area cordoned off'],
  outage: ['Massive blackout across {c} right now', 'Mobile network down all over {c}'],
  accident: ['Major pileup on the expressway in {c}, multiple injured', 'Train derailed outside {c}'],
}
const WEIGHT: Record<string, number> = { violence: 0.85, earthquake: 0.8, fire: 0.75, flood: 0.7, accident: 0.65, outage: 0.5 }
const pick = <T,>(xs: T[]) => xs[Math.floor(Math.random() * xs.length)]
const incidents = new Map<string, Incident>()
let seq = 0

function severity(score: number, cat: string, agree: boolean, count: number): Severity {
  const s = score * WEIGHT[cat] + (agree ? 0.05 : 0) + Math.min(0.2, Math.log10(count) * 0.1)
  return s >= 1.0 ? 'critical' : s >= 0.85 ? 'high' : s >= 0.65 ? 'medium' : 'low'
}

export function nextDemoAlert(): Alert {
  // A few "hot" city/category pairs make incidents grow, like a real unfolding event.
  const hot = Math.random() < 0.3
  const [city, lat, lon] = hot ? CITIES[seq % 3 === 0 ? 1 : 0] : pick(CITIES)
  const category = hot ? (city === 'Tokyo' ? 'earthquake' : 'flood') : pick(Object.keys(TEXT))
  const now = Date.now()
  const key = `${category}|${city}`
  const inc = incidents.get(key) ?? {
    id: `inc-${Math.random().toString(16).slice(2, 10)}`, category, city, lat, lon,
    count: 0, maxScore: 0, severity: 'low' as Severity, firstSeen: now, lastSeen: now,
  }
  const score = hot ? 0.85 + Math.random() * 0.15 : 0.6 + Math.random() * 0.4
  const agree = score > 0.8 && Math.random() < 0.9
  inc.count += 1
  inc.lastSeen = now
  inc.maxScore = Math.max(inc.maxScore, score)
  const sev = severity(score, category, agree, inc.count)
  const order: Severity[] = ['low', 'medium', 'high', 'critical']
  if (order.indexOf(sev) > order.indexOf(inc.severity)) inc.severity = sev
  incidents.set(key, inc)
  seq += 1
  return {
    id: `demo-${seq}`, text: pick(TEXT[category]).replace('{c}', city), city,
    source: pick(['social', 'social', 'news_rss', 'sensor_feed']),
    lat: lat + (Math.random() - 0.5) * 0.3, lon: lon + (Math.random() - 0.5) * 0.3,
    category, confidence: score, eventScore: score, modelsAgree: agree, severity: sev,
    channel: sev === 'critical' ? 'pager+dashboard' : sev === 'high' ? 'email+dashboard' : 'dashboard',
    incidentId: inc.id, incidentSize: inc.count, ingestedAt: now - 150 - Math.random() * 500, routedAt: now,
  }
}

export function demoIncidents(): Incident[] {
  const cutoff = Date.now() - 10 * 60_000
  for (const [k, v] of incidents) if (v.lastSeen < cutoff) incidents.delete(k)
  return [...incidents.values()]
}
