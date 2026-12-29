import { SessionsSkeleton } from '@/components/ui/skeleton'

interface LoadingProps {
  hideHeader?: boolean
}

export default function Loading({ hideHeader = false }: LoadingProps) {
  if (hideHeader) {
    return <SessionsSkeleton />
  }
  return (
    <SessionsSkeleton
      title="User Sessions"
      description="Track IP addresses and JA4 fingerprints generating high request volumes or errors."
    />
  )
}
