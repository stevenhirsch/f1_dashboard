import { useState, useEffect } from 'react'
import { supabase } from '../supabaseClient'
import { parseNeutralisations } from '../utils/raceControl'

export function useRaceControl(sessionKey) {
  const [safetyCarPeriods, setSafetyCarPeriods] = useState([])
  const [retirements, setRetirements] = useState({})
  const [loading, setLoading] = useState(true)

  useEffect(() => {
    if (!sessionKey) { setLoading(false); return }
    setLoading(true)
    supabase
      .from('race_control')
      .select('*')
      .eq('session_key', sessionKey)
      .order('date')
      .then(({ data }) => {
        if (!data) { setLoading(false); return }

        const retirementMap = {}
        for (const row of data) {
          const msg = (row.message ?? '').toUpperCase()
          if (row.driver_number && msg.includes('RETIR')) {
            retirementMap[row.driver_number] = row.message
          }
        }

        // SC / VSC / RED periods (see utils/raceControl.js)
        setSafetyCarPeriods(parseNeutralisations(data))
        setRetirements(retirementMap)
        setLoading(false)
      })
  }, [sessionKey])

  return { safetyCarPeriods, retirements, loading }
}
