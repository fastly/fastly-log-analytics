import React from 'react'
import { Zap } from 'lucide-react'

export function QueryAccelerationBadge({
  accelerated,
  source,
}: {
  accelerated: boolean
  source?: string | null
}) {
  if (!accelerated) {
    return (
      <div className="flex items-center gap-1.5 rounded-full border bg-muted/30 px-2 py-0.5 text-[10px] font-medium text-muted-foreground" data-testid="acceleration-badge" data-accelerated="false">
        <Zap className="h-3 w-3 text-muted-foreground/50" />
        Unaccelerated
      </div>
    )
  }

  return (
    <div className="flex items-center gap-1.5 rounded-full border border-blue-500/30 bg-blue-500/10 px-2 py-0.5 text-[10px] font-medium text-blue-600 dark:text-blue-400" data-testid="acceleration-badge" data-accelerated="true">
      <Zap className="h-3 w-3 fill-blue-500 text-blue-500" />
      Accelerated {source ? `(${source})` : ''}
    </div>
  )
}
