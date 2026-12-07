import { nextStatuses } from './transitions'

describe('nextStatuses', () => {
  it.each([
    ['SCREENED', ['INTERVIEW', 'REJECTED']],
    ['NEEDS_MANUAL_REVIEW', ['INTERVIEW', 'REJECTED']],
    ['INTERVIEW', ['OFFERED', 'REJECTED']],
    ['OFFERED', ['HIRED', 'REJECTED']],
    ['APPLICATION_STATUS_SCREENED', ['INTERVIEW', 'REJECTED']],
  ])('%s -> %j', (from, to) => {
    expect(nextStatuses(from)).toEqual(to)
  })

  it.each(['PENDING', 'SCREENING', 'HIRED', 'REJECTED', 'CANCELLED', 'WHATEVER'])('%s has no transitions', (from) => {
    expect(nextStatuses(from)).toEqual([])
  })
})
