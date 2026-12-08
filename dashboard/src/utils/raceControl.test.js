import { describe, it, expect } from 'vitest'
import { parseNeutralisations } from './raceControl'

const row = (date, lap_number, category, message, flag = null) =>
  ({ date: `2026-11-01T${date}Z`, lap_number, category, message, flag })

const summary = rows => parseNeutralisations(rows).map(p => [p.type, p.lapStart, p.lapEnd])

describe('parseNeutralisations', () => {
  it('handles Mexico 2026: abbreviated VSC, SC ended by red flag, later SC', () => {
    const rows = [
      row('20:12:05', 7, 'SafetyCar', 'VSC DEPLOYED'),
      row('20:14:42', 8, 'SafetyCar', 'VSC ENDING'),
      row('21:04:06', 44, 'SafetyCar', 'SAFETY CAR DEPLOYED'),
      row('21:06:02', 45, 'Other', 'RED FLAG - RACE SUSPENDED'),
      row('21:06:02.5', 45, 'SessionStatus', 'SESSION ABORTED'),
      row('21:45:00', 46, 'SessionStatus', 'SESSION STARTED'),
      row('22:05:02', 59, 'SafetyCar', 'SAFETY CAR DEPLOYED'),
      row('22:11:09', 62, 'SafetyCar', 'SAFETY CAR IN THIS LAP'),
    ]
    expect(summary(rows)).toEqual([
      ['VSC', 7, 8],
      ['SC', 44, 45],
      ['RED', 45, 45],
      ['SC', 59, 62],
    ])
  })

  it('recognises long-form VSC messages and does not treat them as SC', () => {
    const rows = [
      row('20:00:00', 10, 'SafetyCar', 'VIRTUAL SAFETY CAR DEPLOYED'),
      row('20:02:00', 11, 'SafetyCar', 'VIRTUAL SAFETY CAR ENDING'),
    ]
    expect(summary(rows)).toEqual([['VSC', 10, 11]])
  })

  it('closes a period still open at the end of the feed', () => {
    const rows = [
      row('20:00:00', 68, 'SafetyCar', 'SAFETY CAR DEPLOYED'),
      row('20:05:00', 70, 'Flag', 'CHEQUERED FLAG', 'CHEQUERED'),
    ]
    expect(summary(rows)).toEqual([['SC', 68, 70]])
  })

  it('detects a red flag from the Flag category', () => {
    const rows = [
      row('20:00:00', 3, 'Flag', 'RED FLAG', 'RED'),
      row('20:30:00', 3, 'SessionStatus', 'SESSION RESUMED'),
    ]
    expect(summary(rows)).toEqual([['RED', 3, 3]])
  })
})
