# Release safety and recovery

## Before enabling a freeze gate

- Give Flux UI read access to the primary OCI repository. Configure the Helm value `promotion.oci.existingSecret` or supply the registry credentials to the server. A working pull secret on source-controller alone does not give the UI access. The primary tag must resolve to a digest, including for emergency releases.
- Retain untagged manifests and their layers for the entire detection, approval and recovery window. Verify you can pull the previous digest after moving a test tag. A digest identifies an artifact but cannot restore a deleted one.
- Keep source-controller's artifact storage persistent across pod restarts. Leave `spec.suspend` and `spec.ref.digest` under gate control on managed sources. Check the ownership warning before enabling a pipeline.
- Use a shared state namespace for all replicas. In a pod this defaults to the pod namespace. Outside the cluster, set `--state-namespace` explicitly. The service account needs the chart's state and Lease permissions. Without state, history is in memory and replicas cannot elect a shared leader.
- Use matching commit metadata on both environment builds. If the builder omits it, review the weaker time-based correlation and keep `buildSkew` below the soak time. Pinning prevents substitution during fetch. It cannot establish that two different environment artifacts have identical content.

## Follow one release

1. On **Releases**, select the application and inspect the waiting step. Check the proving environment, primary digest, required soak, approvals and freeze. A projected time depends on those conditions remaining true.
2. Open **Cluster activity**. The left column shows decisions and requests. The right column reads the connected management clusters' OCIRepositories, consumer status and Kubernetes Events. Compare the fetched revision and applicable target with the proposed digest. With a remote kubeconfig, the HelmRelease lives on the management cluster. Verify workload readiness on the remote target separately when needed.
3. Review the proposed changes. The UI checks the current plan again on submission. The existing direct HTTP action clients remain compatible. Each write is subject to its usual authorization. Multi-object operations can partially succeed, so check the result. Automated actions run according to policy without an interactive prompt.
4. A gate opens by writing the hold annotation, `spec.suspend=false` and the primary `spec.ref.digest` together. The source's tag stays in place. The UI requests reconciliation. Once Flux reports the new digest, the gate closes and removes the temporary pin. The consumers continue to reconcile. A short transition may finish between five-second observations. The action log retains the requested change.
5. Wait for health verification. A successful API write alone does not establish that the build reached the target. An expired fetch with no new build is recorded as superseded and excluded from DORA counts.

## Check the evidence before approval

**Applications → Compare environments** follows the pipeline's configured source and target suffixes. The source names and digests can differ for the same commit. Check the commit evidence and open the object link for the actual variant. Missing metadata leaves the match unknown.

A freeze-gate approval preview lists workload targets inferred from the current Flux objects. A new build can add or remove targets. The rollback check looks up the current digest in the primary registry. It does not fetch layers or guarantee future retention. Treat an unknown result as a reason to verify recovery manually. The preview is advisory and does not change the configured approval policy.

The application detail and Recovery views refresh on changes and poll every ten seconds while visible. A draft decision survives background updates for its request and digest only. If another build replaces that request, start a new review. Use the release timestamp link in **Release history** to share a retained record. For new gate deployments, search by commit when the primary manifest supplies `org.opencontainers.image.revision`. Earlier records and builds without that metadata remain searchable by digest. The release CSV appends a `Commit` column.

## During an incident

Open **Recovery**. Active failures show the same root causes as Overview, including failures observed during verification. A blocked digest can remain after all consumers recover. Inspect the failed path, the exact blocked build and outstanding verifications. A scoped freeze suspends eligible Kustomizations and HelmReleases. Review the namespace patterns and affected objects first. An empty scope includes all namespaces. A freeze does not stop running pods. When lifting it, the UI resumes objects still marked by that freeze.

When rollback is enabled, a failed release is blocked. The controller pins the previous digest and requests a fetch. The failure becomes **rolled-back** only after the replacement passes verification. The recovery pin remains until the next release. If the registry no longer serves the digest, the controller re-holds the source and reports the failed recovery. Check retention, registry authentication and source-controller events. Restore the artifact or qualify a new build. Unblocking only clears the recorded block and may allow automation to proceed.

Use **Audit log** and **Release history** to search by actor, object, pipeline or digest, filter by outcome and UTC date, and export matching rows to CSV. These are bounded operational records. The audit log defaults to 1,000 entries (`--audit-max-entries`) and deployment history retains up to 2,000 entries, with a 900 KiB limit per stored document. Export regularly for longer retention. Kubernetes Events can expire or aggregate. For complete API attribution, retain the cluster's Kubernetes audit logs separately.

## Non-production verification drills

Use disposable control planes, a test registry and two UI replicas sharing a Lease. Point a Kustomization at each environment source and have the HelmRelease write a build marker ConfigMap to a separate target control plane. Use only synthetic artifacts. Observe the source spec, artifact revision, Lease holder, target marker, audit log and release history independently.

| Drill | Procedure | Expected result |
| --- | --- | --- |
| Stale decision | Leave the approval dialog open for A. Replace the tag, wait for a new request and submit the original preview. | The review is refused and the source stays held. |
| Competing reviewers | Open two previews for a release needing one approval. Confirm one, then the other. | Only one confirmation starts a release. The second must refresh. |
| Live handoff | Keep the application and Recovery open through the failed chart drill. | Recovery identifies the failing HelmRelease before verification finishes. The application shows the verified rollback without a reload. |
| Overwrite and failover | Pause the primary source controller. Approve A, confirm its pin, repoint the tag to B, stop the active UI leader and resume source-controller. | The target receives A. The successor re-holds the source and clears the release pin. |
| Failed chart | Retain A by digest. Supply a valid proving build and a primary variant referencing a missing chart. | The failed digest is blocked. The primary fetches A, re-holds with its recovery pin and verifies consumer health. |
| Lost artifact | Repeat the failed chart drill with A unavailable by digest during recovery. | The source re-holds after the fetch deadline. Timeline, audit and history report a failed rollback. The previous build is not marked bad merely because it could not be fetched. |
| Registry access lost | Disable registry access in the fixture before planning a new release. | The gate remains closed. Neither approval nor an override opens an unpinned fetch. |

The approval, handoff, failover and rollback drills used isolated Kubernetes API servers, etcd, Flux source, kustomize and helm controllers, and a local OCI registry. The marker verifies remote Helm delivery. The lab had no worker nodes, so pod scheduling, application traffic and production registry lifecycle policies remain environment-specific checks. The registry access case is covered by automated service tests.
