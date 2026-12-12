# Getting started: local first, then in the cluster

This is the path we tested in the lab: look at the fleet from a laptop
without changing anything, decide how each cluster takes its versions,
try promotions locally, then install the chart with Keycloak, pipelines and
approvals. Every command below was run in the lab against three Flux
clusters (dev1, dev2, staging) and a plain-HTTP registry.

## 0. What you need

- Flux v2.x in every cluster (`source.toolkit.fluxcd.io/v1` OCIRepository,
  `helm.toolkit.fluxcd.io/v2` HelmRelease).
- A kubeconfig (or context) for each cluster.
- For promotions by re-tag (`oci-retag`): a registry user name and
  password or token allowed to push tags. fluxcd-ui speaks OCI
  Distribution v2 with basic or bearer-token auth; it does not use cloud
  workload identity (ECR/GCR/ACR need a token, see "Open points").
- For the in-cluster install: Helm 3, and Keycloak (or another OIDC
  provider) if people sign in.

## 1. Look at the fleet from a laptop (changes nothing)

Build the binary (or copy it out of the image) and describe the clusters:

```bash
go build -o fluxcd-ui ./cmd/fluxcd-ui
```

```yaml
# clusters.yaml
clusters:
  - name: dev1
    tier: dev
    order: 1
    kubeconfig: /home/me/.kube/dev1.yaml   # or: context: dev1
    ociTag: dev1        # the tag this cluster's OCIRepositories follow (oci-retag)
  - name: dev2
    tier: dev
    order: 2
    kubeconfig: /home/me/.kube/dev2.yaml
    ociTag: dev2
  - name: staging
    tier: staging
    order: 3
    kubeconfig: /home/me/.kube/staging.yaml
    ociTag: staging
pipelines:              # optional here: shown, not run, without --enable-actions
  - name: fleet
    match: {kinds: ["OCIRepository"], names: ["web-app", "web-chart"]}
    stages:
      - cluster: dev1
      - cluster: dev2
        autoPromote: true
        mode: oci-retag
        soak: 1m
      - cluster: staging
        mode: oci-retag
        approval: {required: true}
```

```bash
./fluxcd-ui --addr 127.0.0.1:8080 --metrics-addr "" --clusters-config clusters.yaml
```

Open http://127.0.0.1:8080/promotions. Without `--enable-actions` the
instance only reads: every change is refused (HTTP 403), and the release
controller (automatic promotions, rollbacks, freeze windows) does not run;
the log says `actions are disabled: pipelines and freeze windows are shown
but not run`. It uses your own kubeconfig credentials, so it sees what you
can see.

What to check:

- **Promotions matrix**: a row per OCIRepository and HelmRelease, a column
  per cluster. A cluster whose source follows an environment tag shows what
  that tag holds: the chart version a Helm chart was pushed with
  (`org.opencontainers.image.version`), or the `--revision` given to `flux
  push artifact` (`1.4.0@sha1:3ea6de0`, `main@sha1:…`); hover for the tag.
  Clusters holding the same digest are in sync; a different digest is
  "behind" (`minor behind` when both labels are versions).
- **Open a promote preview** (button in a cell that is behind). If the
  object is applied by a Flux Kustomization, the preview says so and does
  not offer a direct patch (see step 2).

## 2. Decide how each cluster takes a new version

fluxcd-ui can promote in four ways (`mode` of a pipeline stage, or chosen
in the preview):

| How the target cluster's OCIRepository gets its version | Mode | Notes |
| --- | --- | --- |
| A Kustomization applies it, and its `spec.ref.tag` is the cluster's own tag (`dev2`, `staging`) | `oci-retag` | fluxcd-ui moves that tag in the registry to the digest the previous cluster runs, then reconciles the OCIRepository. Nothing in the cluster or in Git changes. **Tested end to end.** |
| Each cluster gets its own per-cluster build on an overwritten tag (e.g. `1.0.0`), and you cannot change the builder | `freeze-gate` | fluxcd-ui holds the target `OCIRepository` suspended (`gate-hold` annotation) while keeping Kustomizations/HelmReleases active, detects pending builds via OCI `HEAD`, resumes for one fetch once backup soaks/approves, and immediately re-holds. |
| A Kustomization applies it, and the version is written in Git | `git-pr` | Opens a PR changing the tag (and pinning the digest). Not tested in the lab. |
| Created by hand / not applied by a Kustomization | `cluster-patch` (default) | Patches `spec.ref` in the cluster, pinning the tested digest. |

**The guard.** A direct patch of an object applied by a Flux Kustomization
or Flux Operator (`ResourceSet` / `FluxInstance`) would be put back by the
controller at its next reconciliation, and a digest the patch pinned would
stay behind after the source moves on (we reproduced this: `spec.ref` ended
up with the Kustomization's tag and fluxcd-ui's old digest). So objects
labelled `kustomize.toolkit.fluxcd.io/name`, `fluxcd.controlplane.io/name`,
or `resourceset.fluxcd.controlplane.io/name` are never patched directly: the
preview explains why, the server refuses a forged request (HTTP 409, audited
as denied), and a pipeline stage in `cluster-patch` mode reports it once
(`promotion-failed`) instead of promoting. Escape hatches: annotate the
object `kustomize.toolkit.fluxcd.io/reconcile: disabled`,
`fluxcd.controlplane.io/reconcile: disabled`, or
`kustomize.toolkit.fluxcd.io/ssa: IfNotPresent`, or delete the owning
Kustomization.

**Before enabling `freeze-gate`:**
1. Verify that your parent Kustomization or Flux Operator does not own
   `spec.suspend` (i.e. manifests omit `spec.suspend: false`):
   `kubectl get ocirepositories -A -o yaml --show-managed-fields`
2. Check whether your artifacts already carry `org.opencontainers.image.revision`
   (which enables exact commit matching between backup and primary):
   `kubectl get ocirepositories -A -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.status.artifact.metadata}{"\n"}{end}'`
3. Back `source-controller`'s `/data` volume with a small PVC (for example
   via a Flux Operator `FluxInstance` kustomize patch) so cached tarballs
   survive `source-controller` pod restarts while `OCIRepository` objects are
   held suspended.
4. Provide read-only registry credentials (`promotion.oci.existingSecret`)
   to resolve the primary digest with OCI `HEAD`. A release requires a known
   primary digest, including during an emergency override. Keep untagged
   manifests through the rollback window. See [Release safety](release-safety.md).

**HelmReleases using `chartRef`.** Promote the chart's OCIRepository row
(with `oci-retag`); the HelmReleases consuming it follow. fluxcd-ui judges
them by digest: helm-controller reports `6.8.0+d0ab3dd8da70`, the chart
version plus the start of the artifact digest.

**Readable labels.** With environment tags, the label is what people read
everywhere (matrix, requests, audit, notifications). Push application
artifacts with a meaningful revision, for example:

```bash
flux push artifact oci://registry/web-app:$VERSION --path=./deploy \
  --source="$(git config --get remote.origin.url)" \
  --revision="$VERSION@sha1:$(git rev-parse HEAD)"
```

## 3. Try promotions locally

```bash
./fluxcd-ui --addr 127.0.0.1:8080 --metrics-addr "" --clusters-config clusters.yaml \
  --enable-actions --oci-username "$REG_USER" --oci-password "$REG_TOKEN"
```

Add `--oci-insecure` for a plain-HTTP registry. There is no sign-in
locally: anyone who reaches the port can act with your kubeconfig, so keep
`127.0.0.1`. Without `--state-namespace` the audit trail and requests live
in memory and the release controller runs in this process: **if fluxcd-ui
already runs in one of these clusters, add `--state-namespace <its
namespace>`** so both share the audit trail, requests and rollouts, and
only the holder of the `fluxcd-ui-release-controller` Lease runs the
pipelines (the lab's local run waited on the in-cluster pod's lease and
showed its audit trail).

A first promotion, end to end:

1. Push a new artifact and point the first cluster's tag at it
   (`flux tag artifact oci://registry/web-app:1.2.0 --tag dev1`).
2. The matrix shows dev2 behind. With the pipeline above, dev2 is re-tagged
   automatically after dev1 has been healthy for the soak; otherwise
   **Promote … from dev1** → **Re-tag OCI :dev2 & Reconcile**.
3. Every promotion is verified: dev2 must apply the digest and stay
   healthy (Kustomization and HelmRelease consumers Ready, pods not
   crashing or failing to pull). In a pipeline a failure is rolled back by
   re-tagging the previous digest and the failed digest is blocked; a
   fixed push of the same tag is a new digest and goes through.

## 4. Install in the cluster

### Secrets

```bash
kubectl create namespace fluxcd-ui

# Remote clusters (one Secret each, discovered by label)
kubectl -n fluxcd-ui create secret generic dev2-kubeconfig --from-file=kubeconfig=dev2.yaml
kubectl -n fluxcd-ui label secret dev2-kubeconfig fluxcd-ui.jaredpricedev.io/cluster=true
kubectl -n fluxcd-ui annotate secret dev2-kubeconfig \
  fluxcd-ui/cluster-name=dev2 fluxcd-ui/tier=dev fluxcd-ui/order=2 fluxcd-ui/oci-tag=dev2

# Registry credentials for oci-retag
kubectl -n fluxcd-ui create secret generic fluxcd-ui-oci \
  --from-literal=username="$REG_USER" --from-literal=password="$REG_TOKEN"

# OIDC client secret and a random session secret
kubectl -n fluxcd-ui create secret generic fluxcd-ui-oidc \
  --from-literal=client-secret="$KC_CLIENT_SECRET" \
  --from-literal=session-secret="$(openssl rand -hex 32)"
```

The identity in each remote kubeconfig needs, in that cluster: `get`,
`list`, `watch` on the Flux kinds and events, `patch` on them for actions,
and read access to the workloads they manage (the built-in `view`
ClusterRole); the chart's `rbac.yaml` lists the exact rules to copy.

### Values

The lab's values, trimmed:

```yaml
actions:
  enabled: true

multiCluster:
  clusters:
    - name: dev1
      tier: dev
      order: 1
      inCluster: true
      ociTag: dev1
  secretDiscovery:
    enabled: true            # dev2, staging from the Secrets above

promotion:
  oci:
    existingSecret: fluxcd-ui-oci
    insecure: false          # true only for a plain-HTTP registry

pipelines:
  - name: fleet
    match: {kinds: ["OCIRepository"], names: ["web-app", "web-chart"]}
    stages:
      - cluster: dev1
      - cluster: dev2
        autoPromote: true
        mode: oci-retag
        soak: 10m
        verify: {timeout: 10m, healthyFor: 5m, failureGrace: 2m}
      - cluster: staging
        mode: oci-retag
        soak: 1h
        approval: {required: true}
        verify: {timeout: 10m, healthyFor: 5m, failureGrace: 2m}

oidc:
  enabled: true
  issuerURL: https://keycloak.example.com/realms/platform
  clientID: fluxcd-ui
  existingSecret: fluxcd-ui-oidc
  publicURL: https://flux.example.com

authorization:
  mode: groups
  adminGroups: ["k8s-admins"]       # everything, incl. prod, freeze and soak overrides
  operatorGroups: ["k8s-engineers"] # promote/request anywhere, approve non-prod
  viewerGroups: ["k8s-viewers"]     # read-only
```

```bash
helm upgrade --install fluxcd-ui charts/fluxcd-ui -n fluxcd-ui -f values.yaml
```

### Keycloak

- Client `fluxcd-ui`: OpenID Connect, client authentication on, standard
  flow; valid redirect URI `https://flux.example.com/auth/callback`, post
  logout redirect `https://flux.example.com/*`.
- Groups in the token: a *Group Membership* mapper (claim `groups`, "Full
  group path" either way; the leading `/` is stripped).
- If pods reach Keycloak at another address than browsers (in the lab:
  `http://172.16.0.5:8180` inside, a public https URL outside), set
  `issuerURL` to the internal one and start Keycloak with
  `KC_HOSTNAME=<public URL>` and `KC_HOSTNAME_BACKCHANNEL_DYNAMIC=true`:
  discovery then gives browsers the public login URL and the pod the
  internal token URL, and the token's `iss` is checked against discovery.

### Who can do what (groups mode)

| | viewer | operator | admin |
| --- | --- | --- | --- |
| See everything | ✓ | ✓ | ✓ |
| Promote directly | | non-prod¹ | ✓ |
| Request a promotion (stages with `approval`) | | ✓ | ✓ |
| Approve a request (not one's own) | | non-prod | ✓ |
| Override a soak or a freeze | | | ✓ |

¹ `authorization.operatorCanPromoteProd: true` (`--operator-can-promote-prod`) lets operators promote prod too.

Tested in the lab: carol (viewer) was refused an approval (403); bob
(operator) could not approve his own request (409) nor skip a soak (403);
alice (admin) approved bob's request and it was executed at once.

## 5. Check it works

- `/promotions`: every cluster appears; versions read as labels.
- Push a new artifact to the first cluster: the stage note under the next
  cluster says `soaking: … healthy in dev1 for 30s of 10m`, then `promoted`.
- `/audit?all=1`: `auto-promote … Re-tagged oci://…@sha256:… (1.2.0@sha1:…) as :dev2`,
  then `verify ok Verified … healthy in dev2`.
- `/promotions` → a stage with approval shows `⏳ 1.2.0 awaiting approval 0/1`
  in the matrix; an operator other than the requester approves.

## Troubleshooting

| You see | Why / what to do |
| --- | --- |
| Preview: "Applied by Flux: … not offered" | The guard (step 2). Use `oci-retag` (stage `mode`, cluster `ociTag`) or `git-pr`. |
| No "Re-tag OCI" button | No registry credentials (`promotion.oci.existingSecret` / `--oci-username`), or the row is a HelmRelease: promote its chart OCIRepository. |
| Stage note "cannot promote by a direct patch" | The stage has no `mode: oci-retag` and its target is applied by a Kustomization. |
| Stage note "… is not healthy in dev1: rolling out to …" for a long time | A consumer has not applied the digest: check that Kustomization/HelmRelease. |
| Warning: "… owns spec.suspend in managedFields" on a `freeze-gate` row | Your manifests explicitly set `spec.suspend: false`, so Server-Side Apply will un-suspend the held `OCIRepository` on its next reconcile. Omit `spec.suspend` in the generated manifest (or hold the parent). |
| Approved `freeze-gate` request is marked `superseded` | Primary's overwritten tag changed in the registry between request creation and approval; wait for backup to soak the newer build and approve the new request. |
| Log: "no state namespace: singleton controllers run in this process without leader election" | Running out of cluster without `--state-namespace`: fine alone, but don't run two such instances with actions against the same clusters. |

## Open points

- **Registry auth.** `oci-retag` needs a user name and password/token. For
  ECR, GCR/Artifact Registry or ACR that means a token that expires (for
  example refreshed into the Secret by a CronJob or External Secrets);
  workload identity is not supported yet.
- **`git-pr` mode** was not exercised in the lab.
- **Labels** come from artifact annotations: artifacts pushed without
  `--revision` or a version annotation show their environment tag and
  digest only.
