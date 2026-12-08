export const COMPOUND_COLOURS = {
  SOFT: '#e8002d',
  MEDIUM: '#ffd800',
  HARD: '#f0f0ec',     // Pirelli white
  INTERMEDIATE: '#39b54a',
  WET: '#0067ff',
  // Dark slate so it can't be mistaken for HARD; deliberately not a Pirelli colour
  UNKNOWN: '#52525b',
}

export const COMPOUND_ORDER = ['SOFT', 'MEDIUM', 'HARD', 'INTERMEDIATE', 'WET', 'UNKNOWN']

export function compoundColour(compound) {
  return COMPOUND_COLOURS[(compound ?? '').toUpperCase()] ?? COMPOUND_COLOURS.UNKNOWN
}
