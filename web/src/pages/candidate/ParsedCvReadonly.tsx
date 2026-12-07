import type { components } from '@/api/schema'

type Parsed = components['schemas']['v1ParsedCV']

/** Read-only sections of the parsed CV that the form does not edit. */
export function ParsedCvReadonly({ parsed }: { parsed: Parsed }) {
  return (
    <div className="space-y-4 text-sm">
      {parsed.email && (
        <p>
          <span className="font-medium">Email: </span>
          {parsed.email}
        </p>
      )}
      {!!parsed.languages?.length && (
        <p>
          <span className="font-medium">Ngôn ngữ: </span>
          {parsed.languages.join(', ')}
        </p>
      )}
      {!!parsed.education?.length && (
        <section>
          <h3 className="font-medium">Học vấn</h3>
          <ul className="list-disc pl-5">
            {parsed.education.map((e, i) => (
              <li key={i}>{[e.school, e.degree, e.major, e.end_year].filter(Boolean).join(' · ')}</li>
            ))}
          </ul>
        </section>
      )}
      {!!parsed.experiences?.length && (
        <section>
          <h3 className="font-medium">Kinh nghiệm</h3>
          <ul className="space-y-2">
            {parsed.experiences.map((x, i) => (
              <li key={i}>
                <p>
                  {x.title} tại {x.company}
                  {x.start ? ` (${x.start} – ${x.end ?? 'nay'})` : ''}
                </p>
                {!!x.highlights?.length && (
                  <ul className="list-disc pl-5 text-slate-700">
                    {x.highlights.map((h, j) => (
                      <li key={j}>{h}</li>
                    ))}
                  </ul>
                )}
              </li>
            ))}
          </ul>
        </section>
      )}
    </div>
  )
}
