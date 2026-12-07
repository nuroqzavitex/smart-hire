import { formatDate, formatSalaryRange, formatVnd } from './format'

describe('format', () => {
  it('formats dates as dd/MM/yyyy', () => {
    expect(formatDate('2026-12-07T10:00:00Z')).toBe('07/12/2026')
  })
  it('formats vnd', () => {
    expect(formatVnd(15000000)).toBe('15.000.000 ₫')
  })
  it('formats salary ranges', () => {
    expect(formatSalaryRange(15000000, 25000000)).toBe('15–25 triệu')
    expect(formatSalaryRange(15000000, undefined)).toBe('Từ 15 triệu')
    expect(formatSalaryRange(undefined, 25000000)).toBe('Đến 25 triệu')
    expect(formatSalaryRange()).toBe('Thoả thuận')
  })
  it('falls back to full vnd for non-million values', () => {
    expect(formatSalaryRange(15500000, 25000000)).toBe('15.500.000 ₫ – 25.000.000 ₫')
  })
})
