# Optional admin mTLS gateway

This companion chart and the standard Compose overlays run **the same Caddy
configuration** (`files/Caddyfile`). The gateway authenticates a client
certificate against a dedicated, operator-owned **admin client CA**, then
overwrites `X-Admin-Gateway-Token` with a server-only credential. It routes
`/api/*`, `/js/*` and `/rum-beacon` to the backend; other requests go to the
frontend. Both app containers receive the same `ADMIN_GATEWAY_SECRET`.

The secret must contain at least 32 random characters. It is not a login token:
never give it to a browser, bootstrap response, client-certificate bundle, URL,
Helm values or log. Do not enable shell tracing while handling it.
`ADMIN_GATEWAY_REQUIRED=1` makes unauthenticated app traffic analyst traffic
even on loopback; cheap health probes remain available. Set that flag only on
deployments configured for mTLS. Include the exact gateway hostname in
`LOCAL_HOSTS`, never `*`. The public ingress must strip `X-Admin-Gateway-Token`,
preserving the legitimate `X-Remote-Analyst` marker.

This companion chart is optional and pairs with
`deploy/chart/fastly-log-analytics`. Installing the companion does not take
ownership of an existing application's Deployments or change its ingest topology.

## Certificate lifecycle (operator machine)

The certificate CLI uses Python 3.12+ and the project's `cryptography` dependency.
Run the commands from the repository root with `uv`. You don't need the OpenSSL
CLI for enrollment. The optional macOS compatibility export below uses OpenSSL.

Keep all generated material **outside the repository**. Use an owner-only
password file (0600, containing a nonempty strong password) for the encrypted
CA signing keys. Set these operator-local paths:

```sh
export ADMIN_PKI="$HOME/.local/share/log-analytics-admin-pki"
export CA_PASSWORD_FILE="$HOME/.local/share/log-analytics-ca-password"
export EXPORT_PASSWORD_FILE="$HOME/.local/share/log-analytics-export-password"
export ADMIN_CLIENT="$HOME/.local/share/log-analytics-admin-client"
export ADMIN_SERVER="$HOME/.local/share/log-analytics-admin-server"
export ADMIN_BUNDLE="$HOME/.local/share/log-analytics-admin-gateway"
export ADMIN_HOST="admin.example.com"
```

Create the CA password file on the signing machine using a password manager
or an interactive editor. Create a separate export password file on the client
for PKCS#12 export. Use mode 0700 for the parent directories and 0600 for the
files. Never send the CA password to the client or put passwords in shell
arguments/history. On the signing machine:

```sh
uv run python scripts/admin_certificates.py init \
  --out "$ADMIN_PKI" --password-file "$CA_PASSWORD_FILE"
uv run python scripts/admin_certificates.py server \
  --state "$ADMIN_PKI" --out "$ADMIN_SERVER" \
  --password-file "$CA_PASSWORD_FILE" --host "$ADMIN_HOST" --days 90
```

`init` creates **separate client and server CAs**, encrypted signing keys and a
random gateway credential. The server CA is for optional private server trust;
a publicly trusted server certificate can replace the generated server leaf.
The gateway's client trust is always `client-ca.crt`, never a platform-wide CA.
`server --host` also accepts IPv4 and emits an **IP SAN**, enabling a direct
private address URL without requiring DNS.

On each client machine generate its private key and CSR locally:

```sh
uv run python scripts/admin_certificates.py client-request \
  --out "$ADMIN_CLIENT" --name operator
```

Transfer **only** `operator.csr` to the operator's CA machine. Sign it there:

```sh
uv run python scripts/admin_certificates.py sign-client \
  --state "$ADMIN_PKI" --out "$ADMIN_CLIENT" \
  --password-file "$CA_PASSWORD_FILE" \
  --csr "$ADMIN_CLIENT/operator.csr" --days 90
```

Return `client.crt` and `client-ca.crt` to the client's `$ADMIN_CLIENT` directory.
For private server TLS, also provide the public `server-ca.crt`. On a separate
CA machine use a different owner-only output directory for `sign-client`;
neither the CLI nor the signer needs the client key. Signing ignores requested
CSR extensions and issues only `clientAuth`, never a CA or a server identity.
`client-request --password-file PATH` optionally encrypts the client key.
Headless verification uses an owner-only unencrypted key; keep it local.

Create the **gateway-only** bundle:

```sh
uv run python scripts/admin_certificates.py bundle \
  --state "$ADMIN_PKI" --out "$ADMIN_BUNDLE" \
  --server-cert "$ADMIN_SERVER/server.crt" \
  --server-key "$ADMIN_SERVER/server.key"
```

It contains exactly `server.crt`, `server.key`, `client-ca.crt` and
`ADMIN_GATEWAY_SECRET`. Neither CA signing key nor any client private key is
copied. All output directories are 0700 and files 0600; commands refuse
overwrites. Certificate/key output inside this checkout is rejected.

## Client installation is explicit

The CLI does **not** modify a keychain, browser trust store, `/etc/hosts` or
system trust. Export an encrypted PKCS#12 file when a browser needs one:

```sh
uv run python scripts/admin_certificates.py export-client \
  --out "$ADMIN_CLIENT" --key "$ADMIN_CLIENT/operator.key" \
  --cert "$ADMIN_CLIENT/client.crt" --ca "$ADMIN_CLIENT/client-ca.crt" \
  --password-file "$EXPORT_PASSWORD_FILE"
```

If the client key is encrypted, also supply `--key-password-file`.
On macOS, open Keychain Access and import `client.p12` into the login keychain,
entering the export password interactively. Import/trust **only the server
CA's public certificate** for private server TLS, or use a publicly trusted
server leaf instead. Firefox may use its own certificate store. Follow the
browser/OS prompts deliberately; do not globally trust the client CA as a
general-purpose server issuer. The client PKCS#12 contains the client identity,
not the gateway credential or CA signing key.

### macOS Keychain rejects the default PKCS#12

The CLI uses `cryptography`'s `BestAvailableEncryption` for PKCS#12.
Some macOS Keychain versions cannot read newer PKCS#12 formats and report a
wrong password or MAC verification failure even when OpenSSL verifies the password.
Export a Keychain-compatible copy directly from the original client key and
certificate, without creating an additional unencrypted key file:

```sh
openssl pkcs12 -export \
  -inkey "$ADMIN_CLIENT/operator.key" -passin pass: \
  -in "$ADMIN_CLIENT/client.crt" -certfile "$ADMIN_CLIENT/client-ca.crt" \
  -certpbe PBE-SHA1-3DES -keypbe PBE-SHA1-3DES -macalg sha1 \
  -passout "file:$EXPORT_PASSWORD_FILE" -out "$ADMIN_CLIENT/client-macos.p12"
```

For an encrypted client key, replace `-passin pass:` with
`-passin "file:$KEY_PASSWORD_FILE"`. Do not use the same file for both
`-passin` and `-passout`: OpenSSL reads them as consecutive lines of that file.
SHA1-3DES is weaker at rest than the default, so keep `client-macos.p12`
owner-only and delete it after importing. Import it interactively, without
`security import -P`, so the password never appears in `argv`. The TLS
handshake and server verification do not change.

### Distinguishing deployments in the browser

Keep a separate client CA and administrator identity for each deployment.
Use a descriptive CSR name, such as `--name FLA-Production-Admin`, instead of
`operator`; the certificate's subject then identifies the deployment in the
browser picker. Use that name for the generated `.csr` and `.key` filenames
in the signing and export commands above.

For a readable Keychain label, add `-name "FLA Production Admin"` to the
`openssl pkcs12 -export` command. Import the new identity and verify
administrator access before removing the old certificate from the browser
keychain. Removing a local certificate is not server-side revocation.

Browsers may remember a selection for a site. Managed automatic selection is
browser-specific and should match only the exact administrator origin and
the intended certificate subject. Do not install a wildcard selection rule
or share one private key across deployments merely to avoid the picker.

Use a hostname resolving to the private listener. A TLS-preserving localhost
port-forward can use `admin.localhost` (issue the server leaf for that exact
name); no wildcard trust or disabled TLS verification is needed.

An IP literal also works (`--host 10.20.30.40` issues an IP SAN). Clients send
**no SNI** for an IP host, which is why the shared `files/Caddyfile` site is
hostless (`https://:8443`):

- A host-addressed site (`https://<host>:8443`) attaches client auth only to a
  TLS policy matching that SNI. A no-SNI handshake fell through to a catch-all
  policy without client auth: a TLS `internal error` when no certificate
  matched the listener's local address (containers, LoadBalancer IPs), or a
  handshake **without** a client certificate when one did.
- The hostless site produces a single TLS policy with no SNI matcher, so
  `require_and_verify` applies to every handshake whatever SNI is sent.
- `strict_sni_host insecure_off` is then safe and required: with one policy
  there is no SNI-selected site to cross, and strict mode would answer 421 to
  every IP-origin request (empty SNI never equals the Host header).
- The Host check moves into the `@admin_host` matcher: requests for any other
  Host are aborted without proxying or credential injection.

`tests/test_admin_certificates.py` pins this with real TLS against an IP origin
(no SNI, IP host, foreign SNI) and asserts the adapted config keeps exactly one
`require_and_verify` policy. Do not add a second site or `default_sni` here.

The chart explicitly sets `ADMIN_GATEWAY_PORT=8443`. Without this override,
Kubernetes service links for a Service named `admin-gateway` inject that variable
as a `tcp://...` URL, not a numeric listener port.

## Single-host Compose

Set these in the **operator-local `.env`**, not in tracked configuration:

- `ADMIN_GATEWAY_HOST`: the server certificate's explicit DNS hostname or IP
  literal (IP SAN). Requests with any other Host header are aborted.
- `LOCAL_HOSTS`: existing allowed hosts plus that exact hostname.
- `ADMIN_GATEWAY_SECRET`: the generated value from the operator-owned
  `gateway-secret` file; keep it server-side.
- `ADMIN_GATEWAY_REQUIRED=1`.
- `ADMIN_GATEWAY_CERT_DIR`: the gateway-only bundle path.
- Optional `ADMIN_GATEWAY_LISTEN_IP`: a private, reachable interface address.
  The safe default is `127.0.0.1`; it is not reachable from another machine.
- Optional `ADMIN_GATEWAY_PORT`: external TLS port; default **9443**. Base
  Compose maps it to 8443 in the shared namespace. The production host-network
  overlay binds Caddy directly to the configured port.
- `ADMIN_GATEWAY_UID` / `ADMIN_GATEWAY_GID`: match the owner of the mounted
  certificate files (default 1000:1000). On a laptop use your actual `id -u` /
  `id -g` values in the local `.env`; do not make the private key world-readable.

Local Compose topology (base Compose shares the backend's network namespace):

```sh
docker compose -f docker-compose.yml -f docker-compose.admin-mtls.yml config --quiet
docker compose -f docker-compose.yml -f docker-compose.admin-mtls.yml up -d --build
```

For a separate local analyst HTTPS endpoint, append
`-f docker-compose.public-https.yml`. The default quickstart remains HTTP-only.
Keep admin mTLS enforced (`ADMIN_GATEWAY_REQUIRED=1`) and set these in the
operator-local `.env`:

- `LOCAL_PUBLIC_HOST`: the exact public endpoint hostname or IP, without a scheme
  or port. Its certificate must cover that name or IP SAN.
- `LOCAL_PUBLIC_CERT_DIR`: an operator-owned directory containing `server.crt`
  and `server.key`. Clients must already trust the issuing CA; never disable TLS
  verification. An existing server bundle may be reused only if its SAN matches.
- Optional `LOCAL_PUBLIC_LISTEN_IP` / `LOCAL_PUBLIC_PORT`: defaults are
  `127.0.0.1` / `443`. Wider publication is an explicit operator decision.

The overlay publishes TLS on the backend-owned shared network namespace and
imports a separate public Caddy site. It strips admin credentials, preserves
analyst markers, and never uses the HTTP site's loopback-as-admin forwarding.
It returns 503 unless admin gateway required mode is enabled. This does not
activate sharing or change its registered public endpoint. Recreate the stack
through the canonical deployment procedure to activate changed port mappings;
a Caddy reload alone cannot publish a Docker port.

Single-host production topology (retain its memory caps, public rate-limit
Caddy image and proxy-trust settings):

```sh
docker compose -f docker-compose.yml -f docker-compose.prod.yml \
  -f docker-compose.admin-mtls.yml -f docker-compose.admin-mtls.prod.yml config --quiet
docker compose -f docker-compose.yml -f docker-compose.prod.yml \
  -f docker-compose.admin-mtls.yml -f docker-compose.admin-mtls.prod.yml up -d --build
```

The new gateway has no HTTP port and uses a read-only certificate bind mount.
Private remote access still needs an independently verified route (VPN/private
network and firewall). Do not expose an unauthenticated frontend/backend socket
or assume a private IP is reachable. Public analyst Caddy remains separate.
Certificate replacement requires recreating the gateway to drop old TLS
sessions and reload trust.

## Portable Kubernetes

Set `NAMESPACE` to the application namespace and `ADMIN_GATEWAY_IMAGE` to the
published image reference described below. The example uses the default Service
names for an application release named `fla`; substitute your actual names if
different. Create the gateway Secret from the gateway-only bundle. Feed the
manifest directly through stdin; do not save it or pass secret values via `--set`:

```sh
kubectl create secret generic admin-gateway -n "$NAMESPACE" \
  --from-file=server.crt="$ADMIN_BUNDLE/server.crt" \
  --from-file=server.key="$ADMIN_BUNDLE/server.key" \
  --from-file=client-ca.crt="$ADMIN_BUNDLE/client-ca.crt" \
  --from-file=ADMIN_GATEWAY_SECRET="$ADMIN_BUNDLE/ADMIN_GATEWAY_SECRET" \
  --dry-run=client -o json |
  kubectl apply --server-side --field-manager=admin-gateway -f -
helm upgrade --install admin-gateway deploy/chart/admin-gateway \
  --namespace "$NAMESPACE" --set-string host="$ADMIN_HOST" \
  --set-string image="$ADMIN_GATEWAY_IMAGE" \
  --set-string existingSecret=admin-gateway \
  --set-string frontendUpstream=fla-fastly-log-analytics-frontend:3000 \
  --set-string backendUpstream=fla-fastly-log-analytics-backend:8000 --wait
```

### Admission policies and images

Both `emptyDir` volumes (Caddy data and the rendered runtime config) set
`sizeLimit` from `emptyDirSizeLimit` (default `64Mi`). Rendering fails if it
is empty, so clusters that require bounded ephemeral storage admit the pod.

With `gateway.enabled=true` (the default), `image` is required and must be built from
[`deploy/admin-gateway/Dockerfile`](../../admin-gateway/Dockerfile). The
upstream `caddy` image cannot run here: its binary carries the
`cap_net_bind_service` file capability, and the kernel refuses to exec a
binary whose file capabilities exceed the bounding set, so the pod
crash-loops with `exec /usr/bin/caddy: operation not permitted` once the
container drops `ALL` capabilities. The gateway listens on 8443 and needs no
capability; the Dockerfile rewrites the binary as a new file (dropping the
capability xattr) and runs as UID 1000.

The CI-built image retained the base layer's capability despite a
guarded `setcap -r` step and a passing build-time check. Replacing the binary
avoids depending on capability-only changes being captured by the builder.
Verify the published digest before deploying it:

```bash
IMG=REGISTRY/PATH/fla-admin-gateway@sha256:DIGEST
docker run --rm --entrypoint /bin/sh --user 0:0 "$IMG" -c 'getcap /usr/bin/caddy'   # prints nothing
docker run --rm --cap-drop ALL --security-opt no-new-privileges --user 1000:1000 "$IMG" caddy version
```

Build and publish it to a registry the cluster admits, then pass a tag or,
preferably, a digest, e.g.
`--set-string image=REGISTRY/PATH/fla-admin-gateway:TAG@sha256:DIGEST`.
Do not request a policy exception or add capabilities to work around either
admission rule. `gateway.enabled=false` reserves only the Service, without
requiring the image, certificate Secret, host or upstreams.

Default exposure is **ClusterIP, TCP 8443 only**:

```sh
kubectl port-forward --address 127.0.0.1 -n "$NAMESPACE" svc/admin-gateway 19443:8443
```

This preserves end-to-end TLS and client authentication at Caddy. The
application must receive the credential through `secretKeyRef` in **both**
containers; **both** receive `ADMIN_GATEWAY_REQUIRED=1`, and backend receives the
exact `LOCAL_HOSTS` entry. Secret changes require restarting the app containers
because their environment is read at startup.

For the main app chart (`deploy/chart/fastly-log-analytics`), enable `adminGateway.enabled=true`,
`adminGateway.existingSecret=admin-gateway`, `adminGateway.host="$ADMIN_HOST"`, and `adminGateway.image="$ADMIN_GATEWAY_IMAGE"`.
This also inserts a controller-independent **public header-sanitizing Caddy**
between the public Ingress and app Services. Install the companion chart
separately with those app Services as upstreams. No ingress controller's
potentially disabled header-snippet feature is required.

For other applications, enforce header stripping at every public ingress and
configure equivalent app environment entries. A provider-neutral Ingress
cannot express TLS passthrough; **do not** point a TLS-terminating Ingress at
this mTLS service. A provider-supported TCP/TLS passthrough controller, or an
operator-configured **internal** `service.type=LoadBalancer` with the
reviewed `service.internalProvider=gke-internal`, can expose it privately.
LoadBalancer mode without this explicit internal provider fails rendering.
It pins `cloud.google.com/load-balancer-type: Internal` and
`networking.gke.io/internal-load-balancer-allow-global-access: "true"`, observed
on the platform's reachable internal ingress Service. These are **GKE-specific**,
not generic Kubernetes defaults. Other providers retain ClusterIP until an
equivalent internal-only adapter is reviewed; no external LB is supported.

The chart includes a gateway NetworkPolicy: inbound TCP 8443 only, DNS egress,
and same-namespace upstream egress on 3000/8000. Restrict
`networkPolicy.ingressFrom` and `networkPolicy.upstreamTo` to your actual topology.
The default empty `ingressFrom` allows connections from any source on 8443;
the client certificate is still required.
NetworkPolicies require an enforcing CNI. The policy does not replace app
ingress isolation: ensure app Services cannot be reached through alternate
public paths. Kubernetes administrators who can read the Secret or exec into
app/gateway pods remain inside the administrative trust boundary.

## Expiry, renewal and emergency revocation

Check leaves before their last 30 days:

```sh
uv run python scripts/admin_certificates.py check \
  --cert "$ADMIN_CLIENT/client.crt" --ca "$ADMIN_CLIENT/client-ca.crt" --days 30
uv run python scripts/admin_certificates.py check --purpose sslserver \
  --cert "$ADMIN_SERVER/server.crt" --ca "$ADMIN_PKI/server-ca.crt" --days 30
```

The default leaf lifetime is 90 days; CA lifetime is 3650 days. Renewal uses a
**new output directory**, fresh key/CSR and freshly signed leaf. Distribute
client identities privately. Replace the gateway server bundle/Secret and
restart/recreate Caddy after server renewal.

Caddy's file trust pool does **not** implement per-client CRL revocation here.
Deleting a client key or renewing its certificate is **not revocation**.
For a compromised client, create a new dedicated client CA with `init` in a
new state directory, reissue all retained clients, replace `client-ca.crt` on
every affected gateway, and restart gateways to drop existing TLS sessions.
For an emergency, remove the old root **without overlap**, accepting a bounded
admin-access outage while retained clients are reissued. An overlap trusts
the compromised certificate until the old CA is removed.

CA rotation need not rotate the server CA/leaf or shared gateway credential:
bundle the new client CA with the existing server identity, and retain the
existing credential using your secret manager. If the server credential may
also be compromised, rotate it in gateway/backend/frontend together and restart
all three; never put the replacement value in rollout command arguments.
Keep CA backups encrypted and outside the cluster.

## Validation

```sh
ADMIN_MTLS_TEST_REQUIRED=1 uv run pytest tests/test_admin_certificates.py tests/chart/test_compose_and_gateway_chart.py
```

The flag makes missing Caddy or an unavailable Docker daemon a failure rather
than a skip for the gateway runtime tests. Install Helm and Docker Compose too.
The tests cover real TLS
missing/untrusted/expired/wrong-purpose/success cases, credential overwrite and
analyst-marker removal on SSR and API paths, and Helm renders.
Check the skip summary: skipped tests do not prove the mTLS runtime contract. No test PKI
or Caddy process persists after validation.

After an approved deployment, verify a valid client can reach admin bootstrap
and SSR, no/invalid/expired certificates fail at TLS, and the public analyst
entry never accepts admin credentials. Do not use `curl -k`, disabled browser
TLS verification or a gateway secret header as a substitute for client mTLS.
