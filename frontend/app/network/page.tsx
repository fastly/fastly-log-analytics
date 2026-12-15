import { Suspense } from 'react'

import Loading from './loading'
import NetworkClient from './_sections/NetworkClient'

export default function NetworkPage() {
  return (
    <Suspense fallback={<Loading />}>
      <NetworkClient />
    </Suspense>
  )
}
