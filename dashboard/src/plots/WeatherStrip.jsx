import Plot from '../components/ResponsivePlot'
import { useWeather } from '../hooks/useWeather'

function shiftToLocal(isoString, gmtOffset) {
  if (!gmtOffset) return isoString
  // OpenF1 returns gmt_offset as "08:00:00" or "-05:00:00" (sign optional, seconds present)
  const match = gmtOffset.match(/^([+-]?)(\d{2}):(\d{2})/)
  if (!match) return isoString
  const sign = match[1] === '-' ? -1 : 1
  const offsetMs = sign * (parseInt(match[2]) * 60 + parseInt(match[3])) * 60000
  const shifted = new Date(new Date(isoString).getTime() + offsetMs)
  // Strip the 'Z' so Plotly treats it as a naive local timestamp, not UTC
  return shifted.toISOString().replace('Z', '')
}

function formatOffsetLabel(gmtOffset) {
  if (!gmtOffset) return 'UTC'
  const match = gmtOffset.match(/^([+-]?)(\d{2}):(\d{2})/)
  if (!match) return `UTC (${gmtOffset})`
  const sign = match[1] === '-' ? '-' : '+'
  return `UTC${sign}${match[2]}:${match[3]}`
}

// Sensor dropouts come through as exactly 0 °C — treat them as missing.
// (A genuine 0 °C reading at an F1 race is not a realistic case.)
function validTemp(v) {
  return v == null || v === 0 ? null : v
}

function mean(values) {
  const xs = values.filter(v => v != null)
  return xs.length ? (xs.reduce((s, v) => s + v, 0) / xs.length).toFixed(1) : '—'
}

export default function WeatherStrip({ sessionKey, gmtOffset, weatherData: propData, isMobile }) {
  const { data: fetchedData, loading } = useWeather(propData != null ? null : sessionKey)
  const data = propData ?? fetchedData
  const loading_ = propData != null ? false : loading

  if (loading_) return <p style={{ color: '#a1a1aa' }}>Loading weather…</p>
  if (!data || data.length === 0) return <p style={{ color: '#a1a1aa' }}>No weather data.</p>

  const timestamps = data.map(r => shiftToLocal(r.date, gmtOffset))
  const rainfall = data.map(r => r.rainfall ?? 0)
  const maxRain = Math.max(...rainfall, 1)

  const trackTemps = data.map(r => validTemp(r.track_temperature))
  const airTemps = data.map(r => validTemp(r.air_temperature))
  const avgAir = mean(airTemps)
  const avgTrack = mean(trackTemps)
  const totalRain = rainfall.reduce((s, v) => s + v, 0).toFixed(1)

  const traces = [
    {
      type: 'scatter',
      mode: 'lines+markers',
      name: 'Track temp (°C)',
      x: timestamps,
      y: trackTemps,
      connectgaps: true,
      line: { color: '#e10600', width: 2 },
      marker: { size: 4 },
      yaxis: 'y',
      hovertemplate: 'Track: %{y:.1f}°C<extra></extra>',
    },
    {
      type: 'scatter',
      mode: 'lines+markers',
      name: 'Air temp (°C)',
      x: timestamps,
      y: airTemps,
      connectgaps: true,
      line: { color: '#60a5fa', width: 2 },
      marker: { size: 4 },
      yaxis: 'y',
      hovertemplate: 'Air: %{y:.1f}°C<extra></extra>',
    },
    {
      type: 'bar',
      name: 'Rainfall (mm)',
      x: timestamps,
      y: rainfall,
      marker: { color: 'rgba(100,180,255,0.4)' },
      yaxis: 'y2',
      hovertemplate: 'Rain: %{y:.1f}mm<extra></extra>',
    },
  ]

  const axisBase = {
    gridcolor: 'rgba(255,255,255,0.07)',
    tickfont: { color: '#a1a1aa' },
    linecolor: 'rgba(255,255,255,0.1)',
    zerolinecolor: 'rgba(255,255,255,0.1)',
  }

  const statStyle = {
    display: 'flex',
    flexDirection: 'column',
    gap: '0.15rem',
  }
  const statLabel = { fontSize: '0.7rem', color: '#a1a1aa', textTransform: 'uppercase', letterSpacing: '0.05em' }
  const statValue = { fontSize: '1rem', fontWeight: 'bold', color: '#fafafa' }

  return (
    <div>
      <div style={{ display: 'flex', gap: isMobile ? '1rem' : '2rem', padding: isMobile ? '0.5rem 0.75rem 0.25rem' : '0.75rem 1rem 0.5rem' }}>
        <div style={statStyle}>
          <span style={{ ...statLabel, fontSize: isMobile ? '0.65rem' : '0.7rem' }}>Avg Air Temp</span>
          <span style={{ ...statValue, color: '#60a5fa', fontSize: isMobile ? '0.9rem' : '1rem' }}>{avgAir}°C</span>
        </div>
        <div style={statStyle}>
          <span style={{ ...statLabel, fontSize: isMobile ? '0.65rem' : '0.7rem' }}>Avg Track Temp</span>
          <span style={{ ...statValue, color: '#e10600', fontSize: isMobile ? '0.9rem' : '1rem' }}>{avgTrack}°C</span>
        </div>
        <div style={statStyle}>
          <span style={{ ...statLabel, fontSize: isMobile ? '0.65rem' : '0.7rem' }}>Total Rainfall</span>
          <span style={{ ...statValue, fontSize: isMobile ? '0.9rem' : '1rem' }}>{totalRain} mm</span>
        </div>
      </div>
    <Plot
      data={traces}
      layout={{
        xaxis: {
          title: { text: `Time (${formatOffsetLabel(gmtOffset)})`, font: { color: '#a1a1aa', size: isMobile ? 9 : 12 } },
          type: 'date',
          fixedrange: true,
          tickfont: { size: isMobile ? 8 : 11 },
          ...axisBase,
        },
        yaxis: {
          title: { text: isMobile ? 'Temp (°C)' : 'Temperature (°C)', font: { color: '#e10600', size: isMobile ? 9 : 12 } },
          side: 'left',
          rangemode: 'tozero',
          fixedrange: true,
          tickfont: { color: '#a1a1aa', size: isMobile ? 8 : 11 },
          ...axisBase,
        },
        yaxis2: {
          title: { text: 'Rain (mm)', font: { color: '#60a5fa', size: isMobile ? 9 : 12 } },
          side: 'right',
          overlaying: 'y',
          showgrid: false,
          range: [0, maxRain * 1.3],
          rangemode: 'tozero',
          fixedrange: true,
          tickfont: { color: '#60a5fa', size: isMobile ? 8 : 11 },
          linecolor: 'rgba(255,255,255,0.1)',
        },
        legend: {
          orientation: 'h',
          y: -0.25,
          font: { color: '#fafafa', size: isMobile ? 9 : 12 },
          bgcolor: 'rgba(0,0,0,0)',
        },
        margin: isMobile
          ? { l: 45, r: 50, t: 15, b: 65 }
          : { l: 60, r: 70, t: 20, b: 80 },
        height: isMobile ? 240 : 300,
        paper_bgcolor: '#18181b',
        plot_bgcolor: '#18181b',
        font: { color: '#fafafa' },
      }}
      config={{ responsive: true, displayModeBar: false, scrollZoom: false }}
      style={{ width: '100%' }}
    />
    </div>
  )
}
