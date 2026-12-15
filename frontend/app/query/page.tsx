import { Suspense } from 'react'

import Loading from './loading'
import QueryClient from './_sections/QueryClient'

export default function QueryPage() {
  return (
    <Suspense fallback={<Loading />}>
      <QueryClient />
    </Suspense>
  )
}
