import * as os from 'os'
import { headers } from 'next/headers'
import { isPublicRequest } from '@/lib/networkTrust'
import { CloudVersionFooter } from './CloudVersionFooter'

async function fetchGceMetadata(path: string): Promise<string | null> {
  try {
    // 169.254.169.254 / metadata.google.internal is standard Google Cloud Metadata Server IP
    const res = await fetch(`http://169.254.169.254/computeMetadata/v1/${path}`, {
      headers: { 'Metadata-Flavor': 'Google' },
      next: { revalidate: 3600 }, // Cache for 1 hour
      signal: AbortSignal.timeout(500), // Fail-open after 500ms if not on GCE
    })
    if (res.ok) {
      return (await res.text()).trim()
    }
  } catch {}
  return null
}

export async function ServerFooter() {
  if (
    process.env.STATIC_EXPORT === '1' ||
    process.env.NEXT_PUBLIC_DEPLOYMENT_MODE === 'cloud'
  ) {
    // Static export / Cloud mode: client fetches /version (build_sha)
    return <CloudVersionFooter />
  }
  // The root layout renders this server-side for EVERY request, so the
  // analyst/public check can't live only in the client AppLayout — the footer
  // would already be in the HTML/RSC payload. Requests through Caddy (the
  // analyst/public path; admin uses the SSH tunnel without the marker) get
  // nothing, and we skip the metadata lookups entirely.
  const requestHeaders = await headers()
  if (isPublicRequest(requestHeaders)) return null

  let envName = 'local'
  let machineName = process.env.POD_NAME || os.hostname()

  if (process.env.K8S_CLUSTER_NAME) {
    envName = `k8s-${process.env.K8S_CLUSTER_NAME}`
  } else if (process.env.KUBERNETES_SERVICE_HOST) {
    envName = 'k8s'
  } else {
    // Dynamic Google Compute Engine Metadata Detection (only outside Kubernetes,
    // since GKE/managed Kubernetes pods also respond on 169.254.169.254).
    const gceHostname = await fetchGceMetadata('instance/name')
    const gceProject = await fetchGceMetadata('project/project-id')

    if (gceHostname) {
      envName = 'gce'
      if (gceProject) {
        envName = `gce (${gceProject})`
      }
      machineName = gceHostname
    } else if (process.env.ENV_NAME) {
      envName = process.env.ENV_NAME
    } else if (process.env.NODE_ENV === 'production') {
      envName = 'production'
    }
  }

  const architecture = 'clickhouse'
  const commitHash = process.env.COMMIT_HASH || 'unknown'

  return (
    <footer className="mt-12 py-4 border-t border-border/50 text-center text-[11px] font-mono text-muted-foreground select-none">
      Admin View • {architecture} • {envName} • {machineName} • commit:{commitHash}
    </footer>
  )
}
