import { Suspense } from 'react'

import Loading from './loading'
import UsageClient from './_sections/UsageClient'

export default function UsagePageShell() {
  return (
    <Suspense fallback={<Loading />}>
      <UsageClient />
    </Suspense>
  )
}
