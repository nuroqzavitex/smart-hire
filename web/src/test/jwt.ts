function b64url(obj: unknown): string {
  return btoa(JSON.stringify(obj)).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '')
}

/** Builds an unsigned JWT-shaped string for tests (the SPA never verifies signatures). */
export function makeJwt(claims: { sub: string; role: 'candidate' | 'recruiter' | 'admin' }): string {
  return `${b64url({ alg: 'none', typ: 'JWT' })}.${b64url(claims)}.sig`
}
