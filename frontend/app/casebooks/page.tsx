import { Suspense } from 'react'

import Loading from './loading'
import CasebooksClient from './_sections/CasebooksClient'

export { CasebooksClient }

export default function CasebooksPage() {
  return (
    <Suspense fallback={<Loading />}>
      <CasebooksClient />
    </Suspense>
  )
}
