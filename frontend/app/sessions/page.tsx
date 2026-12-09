import { Suspense } from 'react'

import { PageHeader } from '@/components/ui/confirm-dialog'
import Loading from './loading'
import SessionsClient from './_sections/SessionsClient'

export {
  SessionsClient,
  SessionsTable,
  ScoringControls,
  type SessionsTableProps,
  type ScoringControlsProps,
} from './_sections/SessionsClient'

export default function SessionsPage() {
  return (
    <div className="space-y-6">
      <PageHeader
        title="User Sessions"
        description="Track IP addresses and JA4 fingerprints generating high request volumes or errors."
      />
      <Suspense fallback={<Loading hideHeader />}>
        <SessionsClient hideHeader />
      </Suspense>
    </div>
  )
}
