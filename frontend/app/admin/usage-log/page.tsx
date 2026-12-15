import { Suspense } from 'react'

import Loading from './loading'
import { UsageLogClient } from './_sections/UsageLogClient'

export default function UsageLogPage() {
  return (
    <Suspense fallback={<Loading />}>
      <UsageLogClient />
    </Suspense>
  )
}
