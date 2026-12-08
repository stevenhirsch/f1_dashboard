// Shared parsing of race_control rows into neutralisation periods (SC / VSC / RED).
// Every chart that shades these periods must use this so they agree.
//
// Periods are expressed in race-control lap numbers (the leader's lap), inclusive.

export const NEUTRALISATION_STYLES = {
  SC:  { fill: 'rgba(255,200,0,0.25)',   line: 'rgba(200,150,0,0.6)',  text: '#c99a00', label: 'SC' },
  VSC: { fill: 'rgba(180,180,180,0.22)', line: 'rgba(140,140,140,0.6)', text: '#9a9a9a', label: 'VSC' },
  RED: { fill: 'rgba(225,6,0,0.30)',     line: 'rgba(225,6,0,0.8)',    text: '#ef4444', label: 'RED' },
}

function isRedFlag(row) {
  const msg = (row.message ?? '').toUpperCase()
  // Word boundary matters: "CHEQUERED FLAG" contains the substring "RED FLAG"
  return /\bRED FLAG\b/.test(msg) ||(row.category === 'Flag' && (row.flag ?? '').toUpperCase() === 'RED')
}

function isResumption(row) {
  const msg = (row.message ?? '').toUpperCase()
  return row.category === 'SessionStatus' && (msg.includes('STARTED') || msg.includes('RESUMED'))
}

/**
 * @param {Array<{date, lap_number, category, flag?, message}>} rows
 * @returns {Array<{type: 'SC'|'VSC'|'RED', lapStart, lapEnd, dateStart, dateEnd}>}
 */
export function parseNeutralisations(rows) {
  const sorted = [...(rows ?? [])].sort((a, b) => new Date(a.date) - new Date(b.date))
  const periods = []
  const open = { SC: null, VSC: null, RED: null }
  let lastLap = null

  const close = (type, lap, date) => {
    const p = open[type]
    if (!p) return
    p.lapEnd = Math.max(p.lapStart, lap ?? p.lapStart)
    p.dateEnd = date
    open[type] = null
  }

  for (const row of sorted) {
    const lap = row.lap_number
    if (lap != null) lastLap = lap
    const msg = (row.message ?? '').toUpperCase()

    if (isRedFlag(row)) {
      // A red flag supersedes any running SC/VSC
      close('SC', lap, row.date)
      close('VSC', lap, row.date)
      if (!open.RED && lap != null) {
        open.RED = { type: 'RED', lapStart: lap, lapEnd: null, dateStart: row.date, dateEnd: null }
        periods.push(open.RED)
      }
      continue
    }

    if (open.RED && isResumption(row)) {
      // The resumption lap is the first racing lap after the suspension
      close('RED', lap != null ? lap - 1 : null, row.date)
      continue
    }

    if (row.category !== 'SafetyCar') continue
    const type = msg.includes('VIRTUAL') || msg.includes('VSC') ? 'VSC' : 'SC'

    if (msg.includes('DEPLOYED')) {
      if (!open[type] && lap != null) {
        open[type] = { type, lapStart: lap, lapEnd: null, dateStart: row.date, dateEnd: null }
        periods.push(open[type])
      }
    } else if (
      (type === 'SC' && msg.includes('IN THIS LAP')) ||
      (type === 'VSC' && msg.includes('ENDING'))
    ) {
      close(type, lap, row.date)
    }
  }

  // Anything still open at the end of the feed (e.g. race finished under SC)
  for (const type of Object.keys(open)) close(type, lastLap, null)

  return periods
}
