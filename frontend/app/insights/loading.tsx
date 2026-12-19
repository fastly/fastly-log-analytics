import { DashboardSkeleton, Skeleton } from '@/components/ui/skeleton'
export default function Loading() {
  return (
    <DashboardSkeleton
      title="Anomaly Detection"
      description="Automated anomaly detection comparing recent edge traffic windows against historical baselines across error spikes, latency regressions, cache collapse, bot surges, and origin health."
      showIcon
    >
      <div className="flex items-end gap-2 h-[60px] w-[629px] max-w-full shrink-0">
        <Skeleton className="h-9 w-[140px] rounded-md" />
        <Skeleton className="h-9 w-[160px] ml-2 rounded-md" />
        <Skeleton className="h-9 w-[160px] ml-4 rounded-md" />
        <Skeleton className="h-9 w-[102px] ml-2 rounded-md" />
      </div>
    </DashboardSkeleton>
  )
}
