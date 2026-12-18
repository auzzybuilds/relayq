import type { ReactNode } from 'react'
import { Link, NavLink } from 'react-router-dom'
import type { Theme } from '../hooks/useTheme'

const navItems = [
  { to: '/', label: 'Overview', end: true },
  { to: '/queues', label: 'Queues', end: false },
  { to: '/jobs', label: 'Jobs', end: false },
  { to: '/enqueue', label: 'Enqueue', end: false },
]

export function Layout({
  theme,
  onToggleTheme,
  children,
}: {
  theme: Theme
  onToggleTheme: () => void
  children: ReactNode
}) {
  return (
    <>
      <a href="#main" className="skip-link">
        Skip to main content
      </a>
      <header className="topbar">
        <div className="topbar-inner">
          <Link to="/" className="brand" aria-label="relayq overview">
            <span className="brand-mark" aria-hidden="true">
              rq
            </span>
            <span className="brand-name">relayq</span>
            <span className="brand-sub">operator</span>
          </Link>
          <nav aria-label="Primary" className="nav">
            {navItems.map((item) => (
              <NavLink
                key={item.to}
                to={item.to}
                end={item.end}
                className={({ isActive }) => `nav-link${isActive ? ' nav-link-active' : ''}`}
              >
                {item.label}
              </NavLink>
            ))}
          </nav>
          <button
            type="button"
            className="btn btn-small theme-toggle"
            onClick={onToggleTheme}
            aria-label={theme === 'dark' ? 'Switch to light theme' : 'Switch to dark theme'}
          >
            <span aria-hidden="true">{theme === 'dark' ? '☀' : '☾'}</span>
            <span>{theme === 'dark' ? 'Light' : 'Dark'}</span>
          </button>
        </div>
      </header>
      <main id="main" className="container" tabIndex={-1}>
        {children}
      </main>
      <footer className="footer">
        <div className="container footer-inner">
          <span>relayq · distributed job queue and workflow engine</span>
          <a href="/metrics" className="link-small">
            Prometheus metrics
          </a>
        </div>
      </footer>
    </>
  )
}
