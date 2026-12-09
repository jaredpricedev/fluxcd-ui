# fluxcd-ui

A fast, air-gap-friendly, multi-cluster **Flux CD Control Plane** written in Go + htmx + Tailwind CSS v4.

## Highlights

- **Multi-Cluster Fleet Hub:** Manage `dev`, `staging`, and `prod` clusters from one UI via YAML config (`--clusters-config`), multi-context kubeconfig (`--kubeconfig-contexts`), or Kubernetes Secret auto-discovery (`--cluster-secret-namespace`).
- **Native Keycloak OIDC & Group Gating:** Built-in OpenID Connect (PKCE, JWKS verification, AES-GCM encrypted session cookies, automatic refresh-token rotation, Keycloak `end_session_endpoint` sign-out). Gate the entire UI to authorized Kubernetes engineers (`--oidc-allowed-groups=k8s-engineers,k8s-admins`) and map Keycloak groups directly to **Admin / Operator / Viewer** role tiers with production promotion guards (`--authorization=groups`).
- **OCI + SemVer Promotion Matrix (`/promotions`):** Side-by-side multi-cluster version matrix for `OCIRepository` and `HelmRelease` workloads with automatic SemVer bump classification (`patch`, `minor`, `major`, `digest`), pre-flight YAML previews, **OCI Registry v2 manifest re-tagging**, **GitOps Pull Requests** (GitHub, GitLab, Gitea), direct cluster patch, and **Cluster Freeze Windows** with auto-expiry timers.
- **Release pipelines (`pipelines:`):** Chain clusters into stages in the order versions move (`dev1 → dev2 → staging → prod`, whatever your clusters are called). A stage can **auto-promote** a version that passed the previous stage, require a **soak** time there first, and require **approvals** (four-eyes, approver groups, expiry). Supports `oci-retag`, `git-pr`, `cluster-patch`, and **`freeze-gate`** (holds primary's `OCIRepository` suspended while keeping Kustomizations/HelmReleases active for drift correction, ideal for per-cluster builds on overwritten tags). Every promotion is **verified**; in a pipeline a version that fails is **rolled back automatically** (where applicable) and blocked from further automatic promotion.
- **Scheduled freezes (`freezeWindows:`):** Recurring (`Fri 16:00 → Mon 08:00`, nightly) or one-off (holiday) freezes in a time zone, per cluster or tier, optionally only some namespaces, with a `freeze-exempt` annotation for objects that must keep moving.
- **Environment comparison (`/compare`):** Why does it work in staging and not prod? Versions, digests, spec diff, Helm values diff (audited, permission-gated) and running container images side by side.
- **Durable audit trail & SIEM forwarding:** The audit trail, approvals, rollouts and deployment history are kept in ConfigMaps in the release namespace (shared by replicas, kept across restarts), and audit entries can be shipped to stdout (`audit.logEntries`) or a webhook (`audit.webhook`).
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

The demo's `apps` pipeline promotes what passed dev into staging on its own: within a few minutes payments-api 1.5.0 is verified there, and checkout-ui 2.1.0, which crash-loops in staging, is rolled back and blocked (see `/promotions`). `/insights` shows 90 days of seeded deployment history.

## Deploying with Keycloak OIDC + Multi-Cluster Promotions

Step by step, from a read-only look at the fleet on a laptop to the in-cluster install: [docs/getting-started.md](docs/getting-started.md).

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
      # Workload clusters this management cluster's Flux deploys to through
      # spec.kubeConfig.secretRef. Optional: they name and place targets on
      # the fleet map; an unlisted target is named after its Secret.
      workloads:
        - name: dev-usw2
          secretRef: dev-usw2-kubeconfig
          region: us-west-2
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

Discovered clusters are kubeconfig Secrets (key `kubeconfig` or `value`) carrying that label. Annotations describe them: `fluxcd-ui/cluster-name`, `fluxcd-ui/display-name`, `fluxcd-ui/tier`, `fluxcd-ui/order` (column in the promotions matrix; without it they follow the configured clusters), `fluxcd-ui/oci-tag`, `fluxcd-ui/flux-namespace`, `fluxcd-ui/git-repo`, `fluxcd-ui/git-branch`, `fluxcd-ui/git-path` and `fluxcd-ui/workloads`, the workload clusters it deploys to (`[{name: stg-east, secretRef: stg-east-kubeconfig, region: us-east-1}]`).

> **Keycloak note:** `fluxcd-ui` automatically reads both flat `groups` claims (stripping leading `/` from Keycloak's "Full group path" mapper so `/k8s-engineers` matches `k8s-engineers`) as well as `realm_access.roles` and `resource_access.<clientId>.roles`, and falls back to the OIDC UserInfo endpoint when groups aren't mapped into the ID token.

Clusters from `multiCluster.clusters` and from secret discovery are merged: a discovered secret whose cluster name is already configured is skipped. Without any multi-cluster config the UI still registers its own cluster, so freeze windows and promotions also work in a single-cluster install.

### Freeze windows

Freezing a cluster suspends every Kustomization and HelmRelease that is not already suspended and marks each one with the `fluxcd-ui.jaredpricedev.io/freeze` annotation (reason, user, start, expiry). The freeze lives on those objects rather than in the UI process, so it survives pod restarts and is shared by every replica. Unfreezing resumes only the objects carrying the annotation; anything suspended before the freeze stays suspended. Suspending or resuming an object by hand takes it out of the freeze.

A freeze can be limited to namespaces (glob patterns such as `team-*`): only their objects are suspended and only promotions into them are refused. Objects annotated `fluxcd-ui.jaredpricedev.io/freeze-exempt: "true"` are neither suspended nor blocked.

Promotions into a frozen cluster are refused. A user allowed the `override-freeze` verb (admins under `authorization.mode: groups`, or the `<release>-freeze-override` ClusterRole under RBAC mode) can tick **Override freeze**; the override is written to the audit log.

Recurring and one-off windows are configured with `freezeWindows` in the chart values (or the `freezeWindows:` key of `--clusters-config` / `--policy-config`):

```yaml
freezeWindows:
  - name: weekend
    reason: No production changes over the weekend
    tiers: ["prod"]                 # and/or clusters: ["prod-*"]
    start: "Fri 16:00"              # weekly; "18:00" / "08:00" is daily
    end: "Mon 08:00"
    timezone: Europe/London
  - name: year-end
    clusters: ["prod-eu", "prod-us"]
    namespaces: ["payments", "team-*"]
    from: "2026-12-23 18:00"        # one-off
    until: "2027-01-04 08:00"
    timezone: America/New_York
```

At the start of each occurrence the selected clusters are frozen by `schedule:<name>` until its end (wall-clock times follow daylight saving). A cluster already frozen by hand is left alone. Unfreezing a scheduled freeze by hand ends that occurrence early; the window freezes again at its next occurrence. The promotions page lists active and upcoming windows.

### Release pipelines: auto-promotion, verification and rollback

Stages are not hard-coded: list the clusters in the order versions move through them. An object skips stages whose cluster does not run it, so one pipeline serves apps deployed to only some clusters.

```yaml
pipelines:
  - name: apps
    match:
      kinds: ["OCIRepository"]      # also namespaces and names (globs)
    stages:
      - cluster: dev1
      - cluster: dev2
        autoPromote: true           # promote as soon as dev1 passes
        soak: 10m                   # healthy in dev1 for 10m first
      - cluster: staging
        autoPromote: true
        soak: 1h
      - cluster: prod
        soak: 24h                   # "healthy in staging for 24h"
        mode: git-pr                # cluster-patch (default), git-pr, oci-retag, freeze-gate
        approval: {required: true, minApprovals: 2, groups: ["k8s-admins"]}
        verify: {timeout: 15m, healthyFor: 5m, failureGrace: 2m, rollback: true}
```

- **Passing a stage:** a version has passed a cluster when it is applied (for an `OCIRepository`, by every HelmRelease and Kustomization consuming it), Ready, its workloads are not crash-looping or failing to pull, and it has been so for the next stage's `soak` and at least the stage's own `verify.healthyFor`.
- **Auto-promotion:** the release controller (one replica at a time, holding the `fluxcd-ui-release-controller` Lease) promotes a version that passed into the next `autoPromote` stage, unless that cluster is frozen. Into a stage with `approval.required` it opens a promotion request instead (requested by `pipeline:<name>`). A version is promoted automatically once per stage; after a rollback or a manual change, people decide. Annotate an object `fluxcd-ui.jaredpricedev.io/auto-promote: "false"` (or `"true"`) to override its stage, and `fluxcd-ui.jaredpricedev.io/pipeline: <name>` (or `none`) to choose its pipeline.
- **Approvals:** promotions into such a stage — by hand or by the pipeline — become requests on the promotions page. The requester cannot approve their own request (unless `allowSelfApproval`), approvers must be in `groups` when set, and requests expire after `expiresAfter` (72h). An approved request is made as soon as its soak is met and its target is not frozen. Under `authorization.mode: groups` operators may request any promotion and approve non-prod ones; under RBAC the verbs are `request-promotion` and `approve`.
- **Verification and rollback:** every promotion (manual, approved, automatic) is verified: the version must be applied and healthy for `healthyFor` within `timeout`, and may fail for at most `failureGrace`. In a pipeline stage a version that fails is rolled back to the previous one (even in a freeze, since it restores service), blocked from automatic promotion until someone clicks **Unblock**, and reported. Promotions outside pipelines are verified and recorded, not rolled back. Soak can be skipped by users allowed `override-gates`.

Rollouts, blocked versions and requests are shown on `/promotions`, and every step is in the audit trail and the notifications.

#### Objects that a Kustomization or Flux Operator applies

A direct patch (`cluster-patch`, the default mode) changes the object in the cluster. When a Flux Kustomization (labelled `kustomize.toolkit.fluxcd.io/name`) or **Flux Operator** `ResourceSet` / `FluxInstance` (labelled `fluxcd.controlplane.io/name` or `resourceset.fluxcd.controlplane.io/name`) applies that object, the controller puts its own version back at its next reconciliation, and would keep a digest the promotion pinned after its source moves on. So fluxcd-ui does not patch such objects (for a HelmRelease using `chartRef`, the OCIRepository it takes its chart from):

- the promotion preview explains why and does not offer the direct patch, and the server refuses one posted anyway, as well as a request for one;
- a pipeline stage whose target is applied this way does not promote it: the stage note says why, and a `promotion-failed` notification is sent once per version;
- a rollback of such an object fails with the same reason rather than being undone silently.

Promote these objects with `oci-retag` (each cluster's OCIRepository follows its own tag, `ociTag`, which fluxcd-ui moves to the promoted digest), `freeze-gate` (when each cluster builds its own artifact on an overwritten tag), or `git-pr`, or change the version where the Kustomization takes it from. An object annotated `kustomize.toolkit.fluxcd.io/reconcile: disabled`, `fluxcd.controlplane.io/reconcile: disabled`, or `kustomize.toolkit.fluxcd.io/ssa: Ignore` / `IfNotPresent`, is left alone by the controller and is patched directly as usual; so are objects whose Kustomization no longer exists.

#### Tags that are pushed again

A tag is not a version: `1.5.0` can be pushed again with other content. fluxcd-ui tracks artifacts (tag and digest), so:

- A promotion pins the digest it tested: `spec.ref.tag` is set to the tag (a readable label) and `spec.ref.digest` to the digest, which Flux pulls whatever the tag holds later. In Git-PR mode the manifest gets the same `digest:` field. HelmReleases using `chartRef` pin their chart's OCIRepository to the digest the source cluster runs.
- When the first stage follows a tag that is pushed again, the matrix shows the next stages behind with a **digest** bump, and the pipeline treats the new digest as a new artifact: it soaks again in the source (the soak restarts when the artifact arrives), is promoted automatically again, gets its own approval request (an open request for the old digest is superseded), and is verified and, if it fails, rolled back to the previous digest. A block covers only the digest that failed, so a fixed push of the same tag can go through.
- A rollback of a HelmRelease using `chartRef` restores the chart tag but cannot pin the earlier chart digest (the HelmRelease records only a short hash of it).

#### Environment tags

With `oci-retag`, each cluster's OCIRepository follows its own tag (`ociTag`: `dev1`, `staging`, …) and a promotion moves that tag in the registry to the digest the previous stage runs; the cluster's objects do not change. The tag then says where, not what, so fluxcd-ui shows what it holds: the artifact's `org.opencontainers.image.version` annotation (set by `helm push`), else its `org.opencontainers.image.revision` (set by `flux push artifact --revision`, e.g. `1.4.0@sha1:3ea6de0`). Clusters are compared by digest; HelmReleases taking their chart from such a source are judged by the digest helm-controller appends to the chart version (`6.8.0+d0ab3dd8da70`).

#### Freeze-gate mode (per-cluster builds on overwritten tags)

When CI builds a separate OCI artifact per cluster (baking environment-specific values into each build) and overwrites the same tag (such as `1.0.0`), `oci-retag` cannot copy the backup cluster's digest onto the primary cluster. `mode: freeze-gate` gates promotion from a backup cluster to a primary cluster with **zero changes to your builder**:

```yaml
pipelines:
  - name: per-cluster-builds
    match:
      kinds: ["OCIRepository"]
      namespaces: ["flux-system"]
    stages:
      - cluster: dev2                 # backup cluster (receives builds first)
      - cluster: dev1                 # primary cluster (held at OCIRepository)
        autoPromote: true
        soak: 30m
        mode: freeze-gate
        freezeGate:
          sourceSuffix: "-dev2"       # optional: map cluster-suffixed names
          targetSuffix: "-dev1"
          buildSkew: 15m              # max CI skew when commit metadata is absent
          fetchTimeout: 2m            # max time unsuspended while fetching 1 build
        approval: {required: true, minApprovals: 1, groups: ["k8s-admins"]}
```

How it works:

- **Hold at `OCIRepository`, keep delivery active:** fluxcd-ui enrolls each matching `OCIRepository` in the target cluster with `spec.suspend: true` and a separate `fluxcd-ui.jaredpricedev.io/gate-hold` annotation (independent of cluster freeze windows). Kustomizations and HelmReleases stay **unsuspended**, so drift correction, `valuesFrom`/`substituteFrom` rotations, and Helm remediation continue running 24/7 against the last proven artifact.
- **Hybrid pending-build detection:**
  - When OCI registry credentials are configured (`promotion.oci.existingSecret` / `--oci-username`), fluxcd-ui issues lightweight `HEAD` requests to detect primary's pending digest without downloading tarballs, inspects the manifest JSON for `org.opencontainers.image.revision` (enforcing exact commit equality between backup and primary when present), and enforces `buildSkew` + mid-soak stability checks when commit metadata is absent.
  - Without registry credentials, it falls back automatically to backup-driven detection (persisting the last released backup digest in durable state).
- **Crash-safe seconds-long release window:** When backup passes soak (and any required approvals are granted), fluxcd-ui transitions `gate-hold` from `held` → `releasing` (`spec.suspend: false`), requests an immediate reconcile, and **re-suspends the `OCIRepository` as soon as `source-controller` pulls the new digest** (or when `fetchTimeout` expires). Even if fluxcd-ui restarts mid-release, the next leader finishes re-holding. Downstream Kustomizations/HelmReleases are then verified healthy while the `OCIRepository` is already re-held.
- **Digest-pinned approvals & break-glass:** High-stakes approval requests pin primary's expected registry digest; if CI overwrites the tag before an approver approves, the request is superseded instead of releasing an untested build. If the backup cluster is offline during an emergency, admins with `override-gates` can still trigger an audited manual release from `/promotions`.
- **Operational notes:**
  - Because `source-controller` stores cached artifacts on an `emptyDir` by default, back `source-controller`'s `/data` volume with a small PVC (e.g. via a Flux Operator `FluxInstance` kustomize patch) so cached tarballs survive pod restarts while `OCIRepository` sources are held.
  - fluxcd-ui checks `managedFields` and displays a warning if `kustomize-controller` or `flux-operator` owns `spec.suspend` (which happens if your manifests explicitly emit `spec.suspend: false`).

### Comparing environments

`/compare?kind=helmreleases&ns=apps&name=payments-api&a=staging&b=prod` (or **Compare environments** under a promotions row, or in the object drawer) shows the object in every cluster, then two clusters side by side: status fields, a diff of the specs (status and server-managed metadata removed), the Helm values diff (loaded on request, only for users allowed `inspect` with `helmRelease.content.enabled`, and audited), and the container images and digests of the workloads it manages.

### Audit trail, durable state and multi-replica HA

With `POD_NAMESPACE` set (the chart does), the audit trail, promotion requests, rollouts, freeze-gate baselines, stage status snapshots and deployment history are kept in ConfigMaps labelled `fluxcd-ui.jaredpricedev.io/state=true` in the release namespace, so they survive restarts and are shared by all replicas. `audit.maxEntries` bounds the trail. `audit.logEntries: true` writes each entry as a JSON log line for a log shipper, and `audit.webhook.url` (with a bearer token from `audit.webhook.existingSecret`) POSTs each entry to a SIEM.

When running with `replicaCount > 1`:
- **Leader-elected singleton loops:** The release controller, scheduled freeze windows, freeze expiry loop, and failure notification watcher all run exclusively on the replica holding the `fluxcd-ui-release-controller` Kubernetes Lease.
- **Atomic promotion execution:** Approved promotion requests are claimed via optimistic compare-and-swap before execution, preventing double-execution when an HTTP approval races with the leader's reconcile loop.
- **Live freeze sync:** Cluster freeze state is read live from each replica's informer cache annotations rather than a one-shot startup snapshot, so freezes and unfreezes on any replica are visible across all replicas immediately.

### Promoting HelmReleases that use `chartRef`

When a HelmRelease takes its chart from `spec.chartRef` → `OCIRepository`, a cluster-patch promotion re-points that OCIRepository's tag (SemVer `+` becomes `_`, as in OCI tags) instead of setting `spec.chart.spec.version`. If that OCIRepository is applied by a Kustomization, the direct patch is refused (see [Objects that a Kustomization applies](#objects-that-a-kustomization-applies)): promote the OCIRepository's row with `oci-retag` instead, and the HelmReleases consuming it follow.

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
