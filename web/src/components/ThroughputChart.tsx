import type { ThroughputPoint } from '../types'

function timeLabel(iso: string): string {
  const d = new Date(iso)
  if (Number.isNaN(d.getTime())) return ''
  return d.toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit', second: '2-digit' })
}

/**
 * Stacked bar chart of finished jobs in 5-second buckets over the last five
 * minutes. Rendered as SVG with no chart library.
 */
export function ThroughputChart({ points }: { points: ThroughputPoint[] }) {
  if (points.length === 0) {
    return (
      <div className="state state-empty chart-empty">
        <h3>No finished jobs yet</h3>
        <p>Completed, failed and dead-letter jobs from the last five minutes appear here as 5-second bars.</p>
      </div>
    )
  }
  const sorted = [...points].sort((a, b) => new Date(a.time).getTime() - new Date(b.time).getTime())
  const totals = sorted.map((p) => p.completed + p.failed + p.dead)
  const max = Math.max(1, ...totals)
  const width = 680
  const height = 210
  const padLeft = 40
  const padRight = 12
  const padTop = 14
  const padBottom = 28
  const plotW = width - padLeft - padRight
  const plotH = height - padTop - padBottom
  const slot = plotW / sorted.length
  const barW = Math.max(3, Math.min(28, slot - 4))

  const yTicks = [0, max / 2, max]
  const summary = sorted.reduce(
    (acc, p) => ({ completed: acc.completed + p.completed, failed: acc.failed + p.failed, dead: acc.dead + p.dead }),
    { completed: 0, failed: 0, dead: 0 },
  )

  return (
    <div className="chart">
      <svg
        viewBox={`0 0 ${width} ${height}`}
        role="img"
        aria-label={`Throughput chart: ${summary.completed} completed, ${summary.failed} failed and ${summary.dead} dead-letter jobs in the shown buckets`}
        className="chart-svg"
        preserveAspectRatio="none"
      >
        {yTicks.map((t) => {
          const y = padTop + plotH - (t / max) * plotH
          return (
            <g key={t}>
              <line x1={padLeft} x2={width - padRight} y1={y} y2={y} className="chart-grid" />
              <text x={padLeft - 8} y={y + 4} textAnchor="end" className="chart-axis">
                {Math.round(t)}
              </text>
            </g>
          )
        })}
        {sorted.map((p, i) => {
          const x = padLeft + i * slot + (slot - barW) / 2
          const hCompleted = (p.completed / max) * plotH
          const hFailed = (p.failed / max) * plotH
          const hDead = (p.dead / max) * plotH
          let y = padTop + plotH
          const rects = []
          if (hCompleted > 0) {
            y -= hCompleted
            rects.push(<rect key="c" x={x} y={y} width={barW} height={hCompleted} className="chart-bar-completed" />)
          }
          if (hFailed > 0) {
            y -= hFailed
            rects.push(<rect key="f" x={x} y={y} width={barW} height={hFailed} className="chart-bar-failed" />)
          }
          if (hDead > 0) {
            y -= hDead
            rects.push(<rect key="d" x={x} y={y} width={barW} height={hDead} className="chart-bar-dead" />)
          }
          return (
            <g key={p.time}>
              {rects}
              <title>
                {`${timeLabel(p.time)}: ${p.completed} completed, ${p.failed} failed, ${p.dead} dead-letter`}
              </title>
            </g>
          )
        })}
        <text x={padLeft} y={height - 8} textAnchor="start" className="chart-axis">
          {timeLabel(sorted[0].time)}
        </text>
        <text x={width - padRight} y={height - 8} textAnchor="end" className="chart-axis">
          {timeLabel(sorted[sorted.length - 1].time)}
        </text>
      </svg>
      <div className="chart-legend" aria-hidden="true">
        <span>
          <i className="dot dot-completed" /> Completed
        </span>
        <span>
          <i className="dot dot-failed" /> Failed
        </span>
        <span>
          <i className="dot dot-dead" /> Dead-letter
        </span>
      </div>
    </div>
  )
}
