export type Severity = 'low' | 'medium' | 'high' | 'critical'

export interface Alert {
  id: string
  text: string
  city: string
  source: string
  lat: number
  lon: number
  category: string
  confidence: number
  eventScore: number
  modelsAgree: boolean
  severity: Severity
  channel: string
  incidentId: string
  incidentSize: number
  ingestedAt: number
  routedAt: number
}

export interface Incident {
  id: string
  category: string
  city: string
  lat: number
  lon: number
  count: number
  maxScore: number
  severity: Severity
  firstSeen: number
  lastSeen: number
}
