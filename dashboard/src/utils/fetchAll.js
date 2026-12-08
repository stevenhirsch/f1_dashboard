// Supabase/PostgREST caps every response at 1000 rows (server max-rows) — and
// .limit() can't raise it — silently truncating large reads such as a race's
// laps (~1200 rows) or intervals (~25k rows). fetchAll pages through with
// .range() until a short page comes back.
//
// `buildQuery` must return a fresh query builder each call (builders are single-use),
// with a deterministic .order() so pages don't overlap or skip rows.
// `concurrency` > 1 requests that many pages at a time (for very large tables).
export const PAGE_SIZE = 1000

export async function fetchAll(buildQuery, { concurrency = 1 } = {}) {
  const rows = []
  for (let page = 0; ; page += concurrency) {
    const results = await Promise.all(
      Array.from({ length: concurrency }, (_, i) => {
        const from = (page + i) * PAGE_SIZE
        return buildQuery().range(from, from + PAGE_SIZE - 1)
      })
    )
    for (const { data, error } of results) {
      if (error) return { data: rows, error }
      rows.push(...(data ?? []))
      if (!data || data.length < PAGE_SIZE) return { data: rows, error: null }
    }
  }
}
