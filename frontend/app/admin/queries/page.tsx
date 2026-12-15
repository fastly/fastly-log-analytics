import { Suspense } from 'react'

import QueriesLoading from './loading'
import QueryMonitorClient from './_sections/QueryMonitorClient'

export default function AdminQueriesPage() {
  return (
    <Suspense fallback={<QueriesLoading />}>
      <QueryMonitorClient />
    </Suspense>
  )
}
