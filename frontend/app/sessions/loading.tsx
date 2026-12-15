import { TableSkeleton } from '@/components/ui/skeleton'

interface LoadingProps {
  hideHeader?: boolean
}

export default function Loading({ hideHeader = false }: LoadingProps) {
  if (hideHeader) {
    return <TableSkeleton rows={12} />
  }
  return (
    <TableSkeleton
      title="User Sessions"
      description="Track IP addresses and JA4 fingerprints generating high request volumes or errors."
    />
  )
}
