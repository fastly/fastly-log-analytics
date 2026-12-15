import { Suspense } from 'react'

import RumLoading from './loading'
import RumPageClient from './_sections/RumClient'

export default function RumPage() {
  return (
    <Suspense fallback={<RumLoading />}>
      <RumPageClient />
    </Suspense>
  )
}
