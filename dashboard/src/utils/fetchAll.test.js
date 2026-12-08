import { describe, it, expect } from 'vitest'
import { fetchAll, PAGE_SIZE } from './fetchAll'

// Minimal stand-in for a Supabase query builder over `total` rows.
function fakeTable(total, { failAt } = {}) {
  const calls = []
  const build = () => ({
    range: async (from, to) => {
      calls.push([from, to])
      if (failAt != null && from >= failAt) return { data: null, error: { message: 'boom' } }
      const data = []
      for (let i = from; i <= Math.min(to, total - 1); i++) data.push({ id: i })
      return { data, error: null }
    },
  })
  return { build, calls }
}

describe('fetchAll', () => {
  it('returns every row past the 1000-row cap', async () => {
    const { build, calls } = fakeTable(2 * PAGE_SIZE + 157)
    const { data, error } = await fetchAll(build)
    expect(error).toBeNull()
    expect(data).toHaveLength(2 * PAGE_SIZE + 157)
    expect(data.at(-1).id).toBe(2 * PAGE_SIZE + 156)
    expect(calls).toHaveLength(3)
  })

  it('makes one extra request when the total is an exact page multiple', async () => {
    const { build, calls } = fakeTable(PAGE_SIZE)
    const { data } = await fetchAll(build)
    expect(data).toHaveLength(PAGE_SIZE)
    expect(calls).toHaveLength(2)
  })

  it('handles empty results', async () => {
    const { build } = fakeTable(0)
    expect((await fetchAll(build)).data).toEqual([])
  })

  it('keeps row order and stops at the short page with concurrency', async () => {
    const { build } = fakeTable(5 * PAGE_SIZE + 3)
    const { data } = await fetchAll(build, { concurrency: 4 })
    expect(data).toHaveLength(5 * PAGE_SIZE + 3)
    expect(data.every((r, i) => r.id === i)).toBe(true)
  })

  it('surfaces errors with the rows fetched so far', async () => {
    const { build } = fakeTable(3 * PAGE_SIZE, { failAt: PAGE_SIZE })
    const { data, error } = await fetchAll(build)
    expect(error).toEqual({ message: 'boom' })
    expect(data).toHaveLength(PAGE_SIZE)
  })
})
