const MILLION = 1_000_000

export function formatDate(iso: string): string {
  const d = new Date(iso)
  const dd = String(d.getUTCDate()).padStart(2, '0')
  const mm = String(d.getUTCMonth() + 1).padStart(2, '0')
  return `${dd}/${mm}/${d.getUTCFullYear()}`
}

export function formatVnd(n: number): string {
  return `${new Intl.NumberFormat('de-DE').format(n)} ₫`
}

const isMillions = (n: number) => n % MILLION === 0

export function formatSalaryRange(min?: number, max?: number): string {
  const hasMin = min != null && min > 0
  const hasMax = max != null && max > 0
  if (!hasMin && !hasMax) return 'Thoả thuận'
  const wholeMin = !hasMin || isMillions(min)
  const wholeMax = !hasMax || isMillions(max)
  if (wholeMin && wholeMax) {
    if (hasMin && hasMax) return `${min / MILLION}–${max / MILLION} triệu`
    if (hasMin) return `Từ ${min / MILLION} triệu`
    return `Đến ${max! / MILLION} triệu`
  }
  if (hasMin && hasMax) return `${formatVnd(min)} – ${formatVnd(max)}`
  return hasMin ? `Từ ${formatVnd(min)}` : `Đến ${formatVnd(max!)}`
}

export const JOB_LEVELS: Record<string, string> = {
  JOB_LEVEL_INTERN: 'Thực tập',
  JOB_LEVEL_JUNIOR: 'Junior',
  JOB_LEVEL_MIDDLE: 'Middle',
  JOB_LEVEL_SENIOR: 'Senior',
  JOB_LEVEL_LEAD: 'Lead',
}
