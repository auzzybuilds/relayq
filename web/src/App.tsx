import { BrowserRouter, Link, Route, Routes } from 'react-router-dom'
import { Layout } from './components/Layout'
import { useTheme } from './hooks/useTheme'
import { EnqueuePage } from './pages/EnqueuePage'
import { JobDetailPage } from './pages/JobDetailPage'
import { JobsPage } from './pages/JobsPage'
import { OverviewPage } from './pages/OverviewPage'
import { QueuesPage } from './pages/QueuesPage'

export function AppRoutes() {
  return (
    <Routes>
      <Route path="/" element={<OverviewPage />} />
      <Route path="/queues" element={<QueuesPage />} />
      <Route path="/jobs" element={<JobsPage />} />
      <Route path="/jobs/:id" element={<JobDetailPage />} />
      <Route path="/enqueue" element={<EnqueuePage />} />
      <Route path="*" element={<NotFoundPage />} />
    </Routes>
  )
}

function NotFoundPage() {
  return (
    <div className="state state-empty">
      <h1>Page not found</h1>
      <p>That view does not exist. Use the navigation above to get back to the dashboard.</p>
      <div className="state-action">
        <Link to="/" className="btn btn-primary">
          Go to overview
        </Link>
      </div>
    </div>
  )
}

export default function App() {
  const { theme, toggle } = useTheme()
  return (
    <BrowserRouter>
      <Layout theme={theme} onToggleTheme={toggle}>
        <AppRoutes />
      </Layout>
    </BrowserRouter>
  )
}
