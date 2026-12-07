import { render, screen } from '@testing-library/react'
import { ScoreBadge } from './ScoreBadge'

describe('ScoreBadge', () => {
  it.each([
    [75, 'bg-green-100'],
    [74, 'bg-amber-100'],
    [50, 'bg-amber-100'],
    [49, 'bg-slate-100'],
  ])('score %d uses %s', (score, cls) => {
    render(<ScoreBadge score={score} />)
    expect(screen.getByText(String(score))).toHaveClass(cls)
  })

  it('rounds to an integer', () => {
    render(<ScoreBadge score={82.46} />)
    expect(screen.getByText('82')).toBeInTheDocument()
  })
})
