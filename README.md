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
- **Delivery Insights & Prometheus metrics:** DORA metrics per tier (deployment frequency, lead time for changes, change failure rate, time to restore) with Elite/High/Medium/Low levels on `/insights`, and a separate `/metrics` listener (`--metrics-addr`, default `:9090`; chart: `metrics.serviceMonitor.enabled`) exposing fleet state, frozen clusters, promotion requests, deployments, DORA gauges and UI request metrics.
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

## Notifications

fluxcd-ui can tell a channel about what happens through it, and about objects that start failing:

| Event | When |
| --- | --- |
| `freeze`, `unfreeze` | a cluster is frozen or unfrozen |
| `promotion`, `promotion-failed` | a manual promotion succeeded or failed |
| `request`, `approval`, `rejection` | a promotion request was opened, approved or rejected |
| `auto-promotion`, `verification-passed`, `verification-failed`, `rollback` | pipeline automation |
| `diagnosis`, `recovered` | a Kustomization or HelmRelease of any connected cluster has been failing for two polls in a row (about a minute), with its 1-click diagnosis headline, and when it is Ready again |

Failures are reported once per failure episode, suspended objects are skipped, and objects already failing when fluxcd-ui starts are not reported until they recovered and fail again. Each notification links into the UI when `notifications.publicURL` (or `oidc.publicURL`) is set. Delivery runs in the background with three attempts per destination; webhook URLs are secrets and are never logged.

```yaml
# values.yaml
notifications:
  publicURL: https://flux.example.com
  events: []        # all; or e.g. ["promotion-failed", "approval", "diagnosis"]
  diagnoses: true   # watch for failing Kustomizations/HelmReleases
  slack:
    existingSecret: fluxcd-ui-slack   # key: webhook-url
  teams:
    existingSecret: fluxcd-ui-teams   # key: webhook-url
  webhook:
    url: https://events.example.com/fluxcd-ui
    existingSecret: fluxcd-ui-webhook # key: token (sent as a bearer token)
  flux:
    enabled: true
```

- **Slack:** create an [incoming webhook](https://api.slack.com/messaging/webhooks) for the channel, then `kubectl -n fluxcd-ui create secret generic fluxcd-ui-slack --from-literal=webhook-url=https://hooks.slack.com/services/...`.
- **Microsoft Teams:** in the channel, add the Workflows template *Post to a channel when a webhook request is received* and store its URL as `webhook-url`. fluxcd-ui posts an Adaptive Card, which legacy Office 365 connector URLs accept too.
- **Webhook:** every event is POSTed as JSON: `{"source": "fluxcd-ui", "type", "severity", "title", "text", "cluster", "tier", "kind", "namespace", "name", "version", "by", "link", "fields", "time"}`.
- **Flux:** events about a Flux object (not cluster freezes) are sent to the notification-controller's event receiver (`--notify-flux-url`, by default `http://notification-controller.flux-system.svc.cluster.local./`) as Flux events with `reportingController: fluxcd-ui`, so your existing Providers and Alerts route them. Flux's default `allow-webhooks` NetworkPolicy already admits this traffic from other namespaces.

An Alert selects them like any Flux event, by the object they are about:

```yaml
apiVersion: notification.toolkit.fluxcd.io/v1beta3
kind: Alert
metadata:
  name: releases
  namespace: flux-system
spec:
  providerRef:
    name: slack-platform
  eventSeverity: info        # "error" for promotion-failed, verification-failed and diagnosis only
  eventSources:
    - kind: HelmRelease
      name: "*"
      namespace: apps        # defaults to the Alert's namespace
    - kind: OCIRepository
      name: "*"
  # Alerts cannot filter on reportingController; match fluxcd-ui's messages instead:
  inclusionList:
    - "^Promot.*"
    - ".* (approved|rejected) the promotion .*"
```

Flux events have no `warning` severity (warnings are sent as `info`), and the notification-controller drops an identical event repeated within five minutes. fluxcd-ui sets the metadata keys `cluster`, `tier`, `version`, `by`, `link` and `type` (prefixed with the object's API group, which the notification-controller strips). In multi-cluster mode the events go to the notification-controller of the cluster fluxcd-ui runs in; the `cluster` metadata names the cluster the object lives in.

The flags are `--notify-slack-webhook-url`, `--notify-teams-webhook-url`, `--notify-webhook-url`, `--notify-webhook-token` (or the `NOTIFY_SLACK_WEBHOOK_URL`, `NOTIFY_TEAMS_WEBHOOK_URL`, `NOTIFY_WEBHOOK_URL` and `NOTIFY_WEBHOOK_TOKEN` environment variables), `--notify-flux-url`, `--notify-events`, `--notify-diagnoses` and `--public-url`.

## Building & Testing

```sh
make build        # compiles Tailwind CSS v4 + bin/fluxcd-ui
make test         # runs unit & HTTP handler test suite
make docker-build # builds multi-arch container image
```

## License

[MIT](LICENSE).
