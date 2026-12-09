# fluxcd-ui

A fast, air-gap-friendly, multi-cluster **Flux CD Control Plane** written in Go + htmx + Tailwind CSS v4.

## Highlights

- **Multi-Cluster Fleet Hub:** Manage `dev`, `staging`, and `prod` clusters from one UI via YAML config (`--clusters-config`), multi-context kubeconfig (`--kubeconfig-contexts`), or Kubernetes Secret auto-discovery (`--cluster-secret-namespace`).
- **Native Keycloak OIDC & Group Gating:** Built-in OpenID Connect (PKCE, JWKS verification, AES-GCM encrypted session cookies, automatic refresh-token rotation, Keycloak `end_session_endpoint` sign-out). Gate the entire UI to authorized Kubernetes engineers (`--oidc-allowed-groups=k8s-engineers,k8s-admins`) and map Keycloak groups directly to **Admin / Operator / Viewer** role tiers with production promotion guards (`--authorization=groups`).
- **OCI + SemVer Promotion Matrix (`/promotions`):** Side-by-side multi-cluster version matrix for `OCIRepository` and `HelmRelease` workloads with automatic SemVer bump classification (`patch`, `minor`, `major`, `digest`), pre-flight YAML previews, **OCI Registry v2 manifest re-tagging**, **GitOps Pull Requests** (GitHub, GitLab, Gitea), direct cluster patch, and **Cluster Freeze Windows** with auto-expiry timers.
- **1-Click Root-Cause Diagnostics & Topology (`/topology`):** Automated causal failure tracing walking upstream sources, transitive `dependsOn` blockers, missing Secrets/ConfigMaps, Helm remediation locks (`Force Reconcile` / `Reset`), copyable `flux` CLI commands, and an interactive pan/zoom **SVG Lineage & Blast-Radius DAG**.
- **Deep Troubleshooting Built In:**
  - Live **Kustomization source-vs-cluster diff** & **source artifact file browser**
  - **HelmRelease values & manifest inspector** + **revision-to-revision unified diff**
  - **Managed Workload & Pod drilldown** (Pod health, `CrashLoopBackOff`/`OOMKilled`/`ImagePullBackOff` container status, live & `--previous` Pod logs, and Rollout Restart)
  - **Flux Controller Health Strip** + filterable controller logs
  - Auto-discovered **Image Automation** (`ImageRepository`, `ImagePolicy`, `ImageUpdateAutomation`), **Notifications** (`Provider`, `Alert`, `Receiver`), and **Flux Operator** (`FluxInstance`, `ResourceSet`, `ResourceSetInputProvider`) on `/automation`
- **Operator UX:** Triage-first **Needs Attention** panel, `Cmd+K` fuzzy command palette, deep-linkable `?inspect=` drawer with wide-mode toggle, Watchlist favorites, Bulk Reconcile/Suspend/Resume, and live **Operator Audit Trail** (`/audit`).

## Instant Local Preview (No Cluster Needed)

Run the built-in 3-cluster (`dev`, `staging`, `prod`) demo fleet locally:

```sh
make run ARGS="--demo --enable-actions"
# Open http://localhost:8080
```

## Deploying with Keycloak OIDC + Multi-Cluster Promotions

```yaml
# values.yaml
actions:
  enabled: true

oidc:
  enabled: true
  issuerURL: https://keycloak.example.com/realms/platform
  clientID: fluxcd-ui
  existingSecret: fluxcd-ui-oidc # keys: client-secret, session-secret
  publicURL: https://flux.example.com
  allowedGroups:
    - k8s-engineers
    - k8s-admins

authorization:
  mode: groups
  adminGroups: ["k8s-admins"]       # full control incl. prod promote & freeze
  operatorGroups: ["k8s-engineers"] # reconcile, suspend, inspect, dev/staging promote
  viewerGroups: ["k8s-viewers"]     # read-only

multiCluster:
  clusters:
    - name: dev
      displayName: Dev (us-west)
      tier: dev
      order: 1
      inCluster: true
      ociTag: dev
      gitRepo: jaredpricedev/fleet-infra
      gitPath: clusters/dev/
    - name: staging
      displayName: Staging (us-east)
      tier: staging
      order: 2
      ociTag: staging
      gitRepo: jaredpricedev/fleet-infra
      gitPath: clusters/staging/
  secretDiscovery:
    enabled: true
    labelSelector: "fluxcd-ui.jaredpricedev.io/cluster=true"

promotion:
  oci:
    existingSecret: fluxcd-ui-oci-creds # keys: username, password
  git:
    provider: github # github, gitlab, or gitea
    existingSecret: fluxcd-ui-git-token # key: token
```

```sh
helm upgrade --install fluxcd-ui charts/fluxcd-ui -n fluxcd-ui --create-namespace -f values.yaml
```

> **Keycloak note:** `fluxcd-ui` automatically reads both flat `groups` claims (stripping leading `/` from Keycloak's "Full group path" mapper so `/k8s-engineers` matches `k8s-engineers`) as well as `realm_access.roles` and `resource_access.<clientId>.roles`, and falls back to the OIDC UserInfo endpoint when groups aren't mapped into the ID token.

Clusters from `multiCluster.clusters` and from secret discovery are merged: a discovered secret whose cluster name is already configured is skipped. Without any multi-cluster config the UI still registers its own cluster, so freeze windows and promotions also work in a single-cluster install.

### Freeze windows

Freezing a cluster suspends every Kustomization and HelmRelease that is not already suspended and marks each one with the `fluxcd-ui.jaredpricedev.io/freeze` annotation (reason, user, start, expiry). The freeze lives on those objects rather than in the UI process, so it survives pod restarts and is shared by every replica. Unfreezing resumes only the objects carrying the annotation; anything suspended before the freeze stays suspended. Suspending or resuming an object by hand takes it out of the freeze.

Promotions into a frozen cluster are refused. A user allowed the `override-freeze` verb (admins under `authorization.mode: groups`, or the `<release>-freeze-override` ClusterRole under RBAC mode) can tick **Override freeze**; the override is written to the audit log.

### Promoting HelmReleases that use `chartRef`

When a HelmRelease takes its chart from `spec.chartRef` → `OCIRepository`, a cluster-patch promotion re-points that OCIRepository's tag (SemVer `+` becomes `_`, as in OCI tags) instead of setting `spec.chart.spec.version`. If the target object carries `kustomize.toolkit.fluxcd.io/*` labels, the preview warns that Flux will revert a direct patch, and recommends the GitOps PR mode.

## Building & Testing

```sh
make build        # compiles Tailwind CSS v4 + bin/fluxcd-ui
make test         # runs unit & HTTP handler test suite
make docker-build # builds multi-arch container image
```

## License

[MIT](LICENSE).
