import { Badge } from '@/components/ui/Badge'

/** Score is on the backend's 0-100 scale (matching.score), not 0-1. */
export function ScoreBadge({ score }: { score: number }) {
  const tone = score >= 75 ? 'success' : score >= 50 ? 'warning' : 'neutral'
  return <Badge tone={tone}>{Math.round(score)}</Badge>
}
