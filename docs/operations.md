# Capacity admission and backup operations

Enable `capacity.enabled` only after cert-manager is available. Two HTTPS webhook
replicas use a resourceVersion-fenced ConfigMap reservation ledger. Admission is
limited to managed Flash Pods/PVCs in the workload namespace, including disposable
verification disks. Other namespaces and unrelated Pods are unaffected.

New Pods require recent kubelet nodefs/imagefs metrics, CPU/memory/request space,
inodes, runtime readiness, affinity/taint compatibility, image expansion and
remaining writable-layer budgets. Defaults leave 25% and at least 10 GiB free;
uncached images reserve six times compressed size, at least 1 GiB. In-flight
reservations prevent simultaneous admissions spending the same headroom.
Requests fail closed when metrics are unknown. Existing Pods are not evicted by
this webhook. Idle scale-to-zero services remain asleep across an update; a real
request refreshes activity and starts the new revision. Controller preflight preserves the prior deployment if a new image
or capacity cannot be validated. Autoscaling, replacement and verification Pods
also pass admission before image pull.

Legacy ReplicaSets may lack image-size annotations. If current inspection cannot
budget that exact image, admission permits only a matching immutable SHA-256
image already cached on an eligible worker and forces `imagePullPolicy: Never`.
The normal compute/filesystem reservations still apply. A missing cache therefore
cannot initiate an unbudgeted download. A different revision's image size is not
used to budget an old ReplicaSet. Storage errors retain verified image metadata
so an unchanged retained workload can still restart.

During a registry 5xx, connection failure or inspection timeout, a new service
may reuse provider-recorded image metadata from the same organization. The
requested repository, SHA-256 digest and resolved image must all match; mutable
tags, other tenants, authentication failures, missing manifests and invalid
content cannot use this fallback. Entrypoint, command, architecture and image
size must be present, and writable capacity is recalculated for the new service.
This does not restore a registry or populate a worker's image cache: an uncached
worker still needs the registry to pull the image.

New automatic persistent allocations are rounded down to MiB before writing a
PVC. This leaves rounding slack inside the combined budget and prevents CSI's
rounded request from making the following reconciliation reject the same size.
Existing homes are never rounded down or shrunk; unchanged rootfs limits remain
unchanged. An explicit whole-GiB persistent size is already aligned.

Longhorn create/grow preflight accounts for the full new replica delta on each
distinct eligible storage node. This is a physical-space guard for new changes,
not a retroactive conversion of legacy thin provisioning to thick provisioning.
The desired replica count follows the storage class or Longhorn's per-engine
default. If Longhorn explicitly enables degraded volume creation, admission can
accept one missing replica, requiring at least two independent healthy storage
nodes and the full delta plus free-space reserve on each. The desired replica
count remains unchanged so storage can rebuild when another node returns.
Missing/invalid policy settings fail closed. A single-copy volume is never
admitted through this exception.
Existing thin-provisioned volumes can still grow, caches can expand, and host
system processes can consume space. Continue monitoring host and Longhorn free
space; this guard does not guarantee capacity under every future write pattern.

## Placement preview

With `capacity.enabled`, the authenticated provider API exposes a placement
preview that builds the same workload template as reconciliation. New or resized
home disks are checked against the Longhorn replica policy. Each requested
initial replica is accounted for in a temporary scheduling model. Rolling
updates also check if one new replica fits alongside the running revision.
The response contains a verdict and a reason code. Host names, device IDs and
reservations stay inside the provider. The preview performs read-only checks
and leaves the admission ledger untouched.

## Liveness probes

An optional `spec.workload.deployment.liveness_check` configures the Kubernetes
`livenessProbe` for the workload container. The check uses a port on the pod
with TCP by default or HTTP when a path is supplied. Existing startup and
readiness endpoints retain their own configuration. For workloads without a
startup endpoint, Flash uses the configured liveness endpoint to protect
startup time before any liveness checks run.

Apply the updated `deploy/helm/heterocloud-flash/crds/flashservices.yaml`
before rolling out the provider. Helm upgrades skip CRDs already installed
from the chart's `crds/` directory. The controller preserves existing probe
fields when reconciling the same generation. A user-requested service update
applies changes to the liveness probe.

## Disposable restore verification

Set `backups.snapshotClass`, `backups.verification.enabled` and optionally
`backups.verification.nodeTag`. A one-replica, Delete-reclaim storage class limits
verification space independently of production's replicated retained homes. The
cluster-wide verifier lease permits only one restore at a time. Verification
requires an immutable provider image including Python. The image is controlled
by the platform, never by the backup owner. Network access is denied and the
restored filesystem is mounted read-only. All temporary resource identities and
owner references are checked before deletion. Success includes verified cleanup.

## Independent S3 copy

`backups.offsite.enabled` adds a UTC CronJob (default 03:17). It requires
verification enabled for the restricted service account. The source Secret
`flash-backup-export-source` contains `config.json` with a bucket-scoped read-only
credential. The separate destination Secret `flash-backup-offsite` contains
`config.json` and `catalog.key` (at least 32 random bytes).

```json
{"endpoint":"https://ACCOUNT.r2.cloudflarestorage.com","bucket":"PRIVATE_BUCKET","region":"auto","access_key":"...","secret_key":"..."}
```

Use an independent private bucket outside the production cluster. Do not use a
public bucket or public website endpoint. Credentials belong in a protected
Secret, never Git, Terraform outputs/state or CLI arguments. Back up `catalog.key`
separately in an access-controlled recovery location; losing it prevents catalog
authentication. R2 public access remains disabled. The copier uses HTTPS and
rejects redirects before forwarding authorization headers. At-rest encryption is
provided by the destination storage service; this is not client-side encryption.

The copier deduplicates blocks by SHA-256, verifies new and reused objects, and
commits HMAC-authenticated catalogs only after all reads succeed. A Kubernetes
lease prevents overlapping exports. Per-backup locks delay deletion while an
export reads immutable ready backups. Catalogs include CSI snapshot metadata, not
Pod environment values. The operator export covers the managed backup bucket.
Backups sent to organization-specific buckets use those destinations' recovery
procedures. Keep seven catalogs by default, preserving active restore
leases; unreferenced blocks are removed only after a two-day grace period.
Limits default to 40 GiB of source objects and 512 GiB of destination objects.
The independent bucket must also have a provider-enforced spending/storage cap
appropriate to the deployment. Do not mistake a second bucket in the same
cluster for protection against cluster loss.

## Recovery to a replacement backup store

Run `offsite.py list` against the independent copy, then select an explicit
committed catalog. Run `restore` with the independent bucket as source and a
**new empty private S3 bucket** as destination:

```sh
python3 -B /usr/local/lib/flash-ops/offsite.py restore \
  --source-config /protected/offsite.json \
  --destination-config /protected/replacement.json \
  --signing-key-file /protected/catalog.key \
  --catalog catalogs/SELECTED.json \
  --metadata-output /protected/recovered-csi-metadata.json \
  --snapshot-manifest-output /protected/recovered-snapshots.json
```

It refuses a nonempty destination, checks the authenticated catalog and all block
hashes, verifies copied objects and holds a renewable source lease against
retention. The optional snapshot manifest validates ready Longhorn backup
bindings before writing to the bucket and emits static CSI bindings with
`Retain` after verification. It also ignores external destinations listed in
older catalogs. Install the original snapshot class and set the replacement
Longhorn backup target to the recovered bucket. Create the bindings on the
replacement cluster with `kubectl create -f /protected/recovered-snapshots.json`
and wait for the snapshots to report `readyToUse` before restoring disks into
new PVCs. Restore PostgreSQL, tenant records and Secret Manager separately.
[Longhorn CSI backup recovery](https://longhorn.io/docs/1.12.1/snapshots-and-backups/csi-snapshot-support/csi-volume-snapshot-associated-with-longhorn-backup/)

## Checks

```sh
python3 -B -m unittest discover -s ops -p 'test_*.py' -v
cargo test --all-targets --locked
helm template heterocloud-flash deploy/helm/heterocloud-flash \
  --set providerAuth.existingSecret=validation --set capacity.enabled=true \
  --set backups.snapshotClass=flash-disk-backup \
  --set backups.verification.enabled=true --set backups.offsite.enabled=true
```
