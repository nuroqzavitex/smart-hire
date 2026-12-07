import { normalizeStatus } from '@/components/StatusBadge'

const TRANSITIONS: Record<string, string[]> = {
  SCREENED: ['INTERVIEW', 'REJECTED'],
  NEEDS_MANUAL_REVIEW: ['INTERVIEW', 'REJECTED'],
  INTERVIEW: ['OFFERED', 'REJECTED'],
  OFFERED: ['HIRED', 'REJECTED'],
}

/** Statuses a recruiter may move an application to (bare names); mirrors services/application domain. */
export function nextStatuses(from: string): string[] {
  return TRANSITIONS[normalizeStatus(from)] ?? []
}
