/**
 * RUM Admin Configuration Page (`/admin/rum`).
 * Mirrors `admin/session-scoring/page.tsx` and `admin/queue/page.tsx`:
 * - Enable/disable RUM via SSE modal
 * - Status display (enabled, drift, capture settings, Faro SDK version)
 * - Pre-allocated layout reservations & manual refresh (admin-only)
 */

import { Suspense } from 'react';
import { Metadata } from 'next';
import { BackToAdminLink } from '@/components/ReportLayout';
import { PageHeader } from '@/components/ui/confirm-dialog';
import { RumStatusPanel } from '@/app/rum/_sections/RumStatusSection';
import { RumPanelFallback } from './loading';

export const dynamic = 'force-dynamic';

export const metadata: Metadata = {
  title: 'RUM Configuration',
};

export default function RumAdminPage() {
  return (
    <div className="space-y-6 min-h-[820px]" data-testid="admin-rum-root">
      <PageHeader
        title="Real User Monitoring"
        description="Configure and monitor RUM collection for your service"
      >
        <BackToAdminLink />
      </PageHeader>

      <Suspense fallback={<RumPanelFallback />}>
        <RumStatusPanel />
      </Suspense>
    </div>
  );
}
