# Kubernetes

lazyview's Kubernetes deployment path of record is the Helm chart
[`deploy/helm/lazyview`](../deploy/helm/lazyview): [`values.yaml`](../deploy/helm/lazyview/values.yaml)
lists every knob and the [chart README](../deploy/helm/lazyview/README.md) walks through the install.
By default it renders the Deployment (including the `setup` initContainer), the ConfigMap
`lazyview-config`, the metrics Service `lazyview-metrics`, the token-less ServiceAccount and the
PodDisruptionBudget. The NetworkPolicy that restricts ingress to the configured namespaces/pods
(normally Prometheus) on port 8080 (`networkPolicy.enabled`, off by default; kubelet probes come from
the pod's own node and must be allowed by the cluster), the ServiceMonitor and the PrometheusRule for
the Prometheus Operator (`prometheus.enabled`, off; needs its CRDs) are optional values. Credentials
come from a Secret `lazyview-db` that you create: the chart takes its name and never a value.

Sizing: the service container's `limits.memory` **is** the engine's memory total — unset
`LAZYVIEW_MEMORY_BUDGET_BYTES` reads the cgroup limit — and the chart ships `requests.memory: 128Mi`
with `limits.memory: 512Mi`; what every engine budget derives from that number, and when to raise
it, is in [performance](performance.md#memory-what-is-bounded-and-by-what).

## Replicas

lazyview runs as a single instance (`replicas: 1`). When it fails it exits, Kubernetes restarts
it, and it resumes from the binlog position saved in the database; changes made in the meantime
are applied after the restart. During a rollout (`maxSurge: 1`) the new pod starts next to the old
one, waits as a standby and takes over the moment the old one stops, so there is no gap.

Optional hot standby: a second replica waits for the active one's lock and takes over within
seconds of it stopping, instead of waiting for a restart (after a node failure it takes longer,
see [below](#rollouts-drains-and-standby)):

```sh
helm install lazyview deploy/helm/lazyview -n lazyview --set replicas=2 --set image.tag=0.2.0
```

`instanceId` is a value on purpose: the pair shares it, because it names the MySQL named lock that
makes one instance active, the row of the saved binlog position in `_lazyview_status` and
`_lazyview_fence` — it is never derived from the pod name.

## Deploy

```sh
# The namespace, labelled once for the restricted Pod Security Standard (the chart creates none).
kubectl create namespace lazyview --dry-run=client -o yaml \
  | kubectl label --local -f - pod-security.kubernetes.io/enforce=restricted \
      pod-security.kubernetes.io/warn=restricted --overwrite | kubectl apply -f -
# The credentials: the chart never takes a credential value, only the name of this Secret.
kubectl -n lazyview create secret generic lazyview-db \
  --from-literal=LAZYVIEW_HOST=db.example.com --from-literal=LAZYVIEW_PORT=3306 \
  --from-literal=LAZYVIEW_USER=lazyview --from-literal=LAZYVIEW_PASSWORD='change-me' \
  --from-literal=LAZYVIEW_DATABASE=app
helm install lazyview deploy/helm/lazyview -n lazyview --set image.tag=0.2.0
kubectl -n lazyview get pods        # with 2 replicas, both READY 1/1: one active, one hot standby
kubectl -n lazyview logs -l app.kubernetes.io/name=lazyview --prefix | grep -E 'standing by|took over|streaming'
```

`helm -n lazyview --create-namespace` creates the Namespace without those labels, and the
`restricted` Pod Security Standard the workload is written for then rejects the pods: label the
namespace once, as above.

* The chart's [Deployment template](../deploy/helm/lazyview/templates/deployment.yaml) runs both
  runs of [one deployment](operations.md#the-two-runs): a `setup` initContainer (`setup.enabled`,
  `args: ["setup"]`) creates and migrates lazyview's own tables and validates the definitions, then
  the service container starts. This makes the two runs one copy-paste step. The initContainer is
  idempotent and runs on every pod start, so a rollout with a new image is also the upgrade step; a
  failing setup fails the pod, which the rollout reports
  (`kubectl -n lazyview rollout undo deployment/lazyview`). The hot standby (`--set replicas=2`)
  means two `setup` initContainers can be in flight at once, and on an upgrade both can find the
  same column missing: the `ADD` the other run already made converges instead of failing the pod.
  Before #666 that race failed the pod with
  `ERROR 1060 (42S21): Duplicate column name 'rebuild'`
  ([the two runs](operations.md#the-two-runs)).
* Simple setup: the initContainer reads the same Secret `lazyview-db` as the service, so the
  install is the one `helm install` above. Advanced setup (three accounts): give it a Secret of its
  own with the setup account — `secret.setupSecret`
  ([server setup](server-setup.md#advanced-setup-recommended-for-production)).
* `image` follows the chart's `appVersion` unless `image.tag` is set. For the published 0.2.0 image,
  install with `--set image.tag=0.2.0`; this makes the `setup` initContainer and the service use the
  same release image. `edge` is built from every push to `main` and may be unstable, so for production
  pin a release tag (`image.tag`), an exact build (`sha-<commit>`) or a digest, and use
  `image.repository` for your own registry.
* With `networkPolicy.enabled`, point `networkPolicy.allowFromNamespaces` at the namespace your
  Prometheus runs in (the default is the namespace labelled
  `kubernetes.io/metadata.name: monitoring`), or scraping stops.
* The Secret may hold `LAZYVIEW_HOST`, `_PORT`, `_USER`, `_PASSWORD`, `_DATABASE` or `LAZYVIEW_DSN`
  (values used verbatim), plus `LAZYVIEW_TLS` and target settings. A password can also come from a
  file the pod mounts, so it never appears in the environment of a `kubectl describe pod`:
  `LAZYVIEW_PASSWORD_FILE=/run/secrets/lazyview_password`, `LAZYVIEW_DSN` with a percent-encoded
  `file:///run/secrets/…` password, or (in a build with the `aws-secrets` feature) an
  `aws-secret://…` reference. All of them: [Secrets](configuration.md#secrets).
* `LAZYVIEW_HEALTH_TOKEN` gates `/metrics` and `/stats` behind `Authorization: Bearer <token>`.
  Set it whenever the endpoint is reachable beyond the pod: the metrics name your views, tables and
  error counts. The three probes ignore it, so kubelet keeps working, and so does
  `lazyview healthcheck`.
* The Secret is read when the container starts. Run
  `kubectl -n lazyview rollout restart deployment/lazyview` after you change it.
* Non-secret settings go under `config`; the chart renders them into the ConfigMap
  `lazyview-config`. The name is stable, so a change rolls the pods through the pod template's
  `checksum/config` annotation, not through a hashed name. A key whose name looks like a credential
  fails the render instead of leaking into the ConfigMap — it belongs in the Secret. All variables:
  [configuration](configuration.md).

Mount the Secret as files instead of variables and point the two `_FILE` variables at them. Values
that are not read by `envFrom` never enter the container's environment:

```yaml
# values-prod.yaml
podSecurityContext:
  fsGroup: 65532
config:
  LAZYVIEW_PASSWORD_FILE: /run/secrets/lazyview_password
  LAZYVIEW_HEALTH_TOKEN_FILE: /run/secrets/lazyview_health_token
extraVolumes:
  - name: secrets
    projected:
      sources:
        - secret:
            name: lazyview-files
            defaultMode: 0440
extraVolumeMounts:
  - name: secrets
    mountPath: /run/secrets
    readOnly: true
```

```sh
kubectl -n lazyview create secret generic lazyview-files \
  --from-file=lazyview_password=./password.txt \
  --from-literal=lazyview_health_token="$(openssl rand -hex 24)"
helm install lazyview deploy/helm/lazyview -n lazyview -f values-prod.yaml --set image.tag=0.2.0
```

The kubelet itself writes Secret volume files, as uid 0 with group `fsGroup`; the container user
never owns them. That is why `values-prod.yaml` sets `fsGroup: 65532` and the volume uses
`defaultMode: 0440`: without `fsGroup` a `0400` file stays `root:root` and unreadable (lazyview
then exits at startup naming the unreadable `_FILE` variable), while `fsGroup: 65532` makes the
kubelet set the volume's group to 65532 and `0440` leaves the files readable by lazyview's group
and by nothing else. Nothing sets `fsGroup` for you: the chart's own `podSecurityContext` ships
`runAsNonRoot`, `runAsUser: 65532`, `runAsGroup: 65532` and `seccompProfile`, not `fsGroup`, so
your values file must set `podSecurityContext.fsGroup` (a `-f` file merges into the shipped block,
which is how the snippet above keeps the `runAs*` fields and adds only `fsGroup`). Both files are
read at container start: after
`kubectl -n lazyview create secret … --dry-run=client -o yaml | kubectl apply -f -`, run
`kubectl -n lazyview rollout restart deployment/lazyview`.

## Probes

| endpoint | Deployment probe | fails (503) when | does not fail for |
|---|---|---|---|
| `/livez` (alias `/healthz`) | `livenessProbe` | the engine loop has made no progress for `LAZYVIEW_LIVENESS_STALL_SECS` (120), or for `LAZYVIEW_LIVENESS_BOOT_STALL_SECS` (900) while it boots: the process is wedged and a restart fixes it | long builds, database outages, binlog lag, hot standby, views in error |
| `/startupz` | `startupProbe` | the same as `/livez`; it does not wait for the database (`?verbose` shows the boot phase) | waiting for the database, checking lazyview's own tables, acquiring the lock |
| `/readyz` | `readinessProbe` as `/readyz?standby=ok&building=ok` | starting; hot standby (except with `?standby=ok`); binlog disconnected longer than `LAZYVIEW_READY_DISCONNECT_GRACE_SECS` (30); a view with no live table yet (except with `?building=ok`); engine stalled; a view in error, but only with `LAZYVIEW_READY_REQUIRE_ALL=true` | a view rebuilding behind its live table, short reconnects |

* `?verbose` lists the individual checks (Kubernetes apiserver style). `?format=json` or
  `Accept: application/json` returns JSON. `?require_all=1` applies the strict view check for a
  single request. `HEAD` works everywhere.
* Booting means: connecting to the source (a connect to an unreachable host can take about 130 s),
  checking lazyview's own tables (the `setup` initContainer has created them; the service may create
  the commit fence when commits are ordered and it is absent, including when healing a dropped fence,
  and uses temporary `_lv_probe_*` views for layout probes), and after taking the lock loading
  definitions, resuming views and opening
  the first binlog stream. A standby boots again when it takes over, long after the startupProbe
  passed, so this budget lives in liveness rather than in the startupProbe. A startupProbe that
  waited for the database would restart pods during a database outage, which does not help.
* `LAZYVIEW_LIVENESS_STALL_SECS` must be at least 30, and at least 2 × the heartbeat
  (`LAZYVIEW_HEARTBEAT_MS`) in seconds + 10 (an idle source only wakes the engine with binlog
  heartbeats). An invalid probe setting is logged as a warning naming the variable; that setting
  falls back to its default or the required minimum, without changing the other settings.
* Views in error do not affect readiness by default. A broken definition is not a fault of the
  pod, and an unready pod would only block rollouts and node drains. The error shows up in the
  `/readyz` body, in `lazyview_views_error` (alert on it) and in `_lazyview_state`.
* Thresholds in the Deployment: startup 2 s × 30 (60 s for the process to start serving).
  Liveness 10 s × 3, so a restart comes about 150 s after the engine loop stalls (930 s while
  booting). Readiness 5 s × 3. `progressDeadlineSeconds: 600`: new pods are Ready within seconds,
  as standbys.
* The endpoint keeps at most 512 connections open. At the limit a new connection replaces an idle
  one (no request bytes for 100 ms, from the client address holding the most connections), so
  idle connections from other clients cannot delay a kubelet probe. Request heads must arrive
  within 2 s.
* `lazyview healthcheck` (exec form, no shell) probes `/livez`. It works in the distroless image:
  `kubectl -n lazyview exec deploy/lazyview -- /lazyview healthcheck`.
  To look at the endpoints, run `kubectl -n lazyview port-forward deploy/lazyview 8080`, then
  `curl 'localhost:8080/readyz?verbose'`.
* With `LAZYVIEW_HEALTH_TOKEN` set, the probes still answer without a header: kubelet cannot sign a
  request, and a probe that needs a secret is a probe that fails closed. Only `/metrics` and
  `/stats` require `Authorization: Bearer <token>`; a missing or wrong one is `401` with
  `WWW-Authenticate: Bearer realm="lazyview"`.

## Rollouts, drains and standby

* Replicas with the same `LAZYVIEW_INSTANCE_ID` share a MySQL named lock on the source. One is
  active. The others are hot standbys: connected, metadata checked, polling the lock every 5 s.
  The chart's `instanceId` (default `default`) lands in the ConfigMap as `LAZYVIEW_INSTANCE_ID`;
  every replica must use the same value.
* How fast a standby takes over depends on how the active pod goes away:
  * It stops (SIGTERM, crash, OOM kill, pod deletion): its connection closes, the server releases
    the lock at once, and the standby takes over within about 5 s.
  * Its node dies, freezes or is cut off from the database: nothing closes the connection, and a
    MySQL named lock is freed only when its session ends. The lock's own session therefore sets its
    own `wait_timeout` to `LAZYVIEW_LOCK_LEASE_MS` (20 s) and is beaten by a task of its own
    (a `DO 1` and an ownership check every `LAZYVIEW_LOCK_HEARTBEAT_MS`, 5 s), so a live pod keeps
    the lock however busy its binlog loop is, while a lost one stops holding it when the server
    waits out the lease: the replacement streams after about one lease plus its own poll (≤ 5 s)
    and its start, with no `KILL` and no human in the loop. Set the lease from your recovery
    objective — it is the time a partitioned node still holds the lock. Lowering the server's
    `wait_timeout` or the database host's `net.ipv4.tcp_keepalive_*` settings is no longer required
    for that recovery; it stays harmless.
* The readiness probe is `/readyz?standby=ok&building=ok`: Ready means "a healthy member of the
  pair", either a standby polling the lock or the active pod streaming the binlog. Plain `/readyz`
  (humans, monitoring, `lazyview_ready`) is stricter, and using it for the probe would break this
  workload:
  * Without `standby=ok`, a `RollingUpdate` could never finish, because a new pod cannot become
    Ready while an old pod holds the lock, and every PodDisruptionBudget would block node drains.
  * Without `building=ok`, the active pod would be unready for the whole of a long first build
    (first deploy, `LAZYVIEW_START_MODE=rebuild`, a purged binlog, a new definition). The
    Deployment would report `Available=False` and, once the progress deadline passes, a failed
    rollout to `kubectl rollout status`, Argo CD and Flux. The PDB would block drains of the
    standby's node, and the ReplicaSet would delete the unready builder first when it scales down.
    `LazyviewViewsNotLive` reports builds that take more than 2 h.
* Strategy `RollingUpdate` with `maxSurge: 1, maxUnavailable: 0`. The new pod becomes Ready as a
  standby, then an old pod is terminated. If that pod was the active one, a standby takes over.
  Standby readiness proves that the image starts, the configuration parses, the source accepts the
  credentials and the `setup` initContainer passed, so lazyview's own tables are there. The setup
  initContainer has already validated the definitions with its own account. Target connections, the
  `REPLICATION SLAVE` / `REPLICATION CLIENT` grants and the service's view reads are only checked
  after a pod takes the lock. A release that breaks those still rolls out and fails
  on takeover; undo it with `kubectl -n lazyview rollout undo deployment/lazyview`. `Recreate` also
  works, but it stops everything first.
* A rollout replaces the active pod, and so does draining its node. A view build in progress (a
  first version, or a new version behind a live table) then starts over on the new active pod.
  Avoid rollouts and drains during long builds.
* PDB `maxUnavailable: 1` with `unhealthyPodEvictionPolicy: AlwaysAllow`. Drains take one pod at a
  time, and crash-looping pods never block them. Preferred pod anti-affinity keeps the active and
  standby pods on different nodes.
* `terminationGracePeriodSeconds: 60`. On SIGTERM lazyview stops reading the binlog, flushes,
  saves the position and releases the lock. Being killed later is also safe, because changes since
  the saved position are re-applied, which gives the same result.
* `enableServiceLinks: false` is required. Otherwise a Service named `lazyview` would inject
  `LAZYVIEW_PORT=tcp://…`, and services named `lazyview-target-*` would inject
  `LAZYVIEW_TARGET_*` variables. lazyview reads all of them as configuration.
* Security: UID/GID 65532, read-only root filesystem, all capabilities dropped,
  `allowPrivilegeEscalation: false`, seccomp `RuntimeDefault`, no service account token. This
  meets the `restricted` Pod Security Standard.
* The chart's `config` pins `LAZYVIEW_HEALTH_ADDR: 0.0.0.0:8080` (the binary default is loopback),
  and an unspecified address (`0.0.0.0` or `[::]:8080`) listens on IPv4 and IPv6, so
  probes work in IPv6-only and dual-stack clusters.

## AWS Secrets Manager (opt-in)

`LAZYVIEW_PASSWORD=aws-secret://prod/lazyview#password` reads the password from Secrets Manager
with the default credential chain. The secret value is in neither the Secret nor the ConfigMap nor
the environment; only the `aws-secret://` reference is stored there. Two things are needed, both
deliberate:

* an image built with the cargo feature: `cargo build --release --features aws-secrets` (the
  published image does not have it, and without it the reference fails at startup instead of being
  used as a password);
* a pod identity: EKS Pod Identity (the agent, no token mount) or IRSA. IRSA needs the service
  account token projected, which the chart turns off (`serviceAccount.automountServiceAccountToken`)
  because lazyview never calls the Kubernetes API, so opt in in your values file:

  ```yaml
  # values-prod.yaml
  serviceAccount:
    annotations:
      eks.amazonaws.com/role-arn: arn:aws:iam::123456789012:role/lazyview-secrets
    automountServiceAccountToken: true
  ```

  The role needs `secretsmanager:GetSecretValue` on that one secret ARN and nothing else.

The secret is fetched at startup, once per password reference; a rotation therefore needs
`kubectl -n lazyview rollout restart deployment/lazyview`. No lazyview-specific variable selects AWS
credentials; the SDK's default chain uses the standard AWS environment, EKS pod identity or instance
profile, so those identity settings determine the account.

## OpenTelemetry

Telemetry is off until the pod is pointed at a declarative-config file, and turning it on with the
Helm chart (the deployment path of record, `deploy/helm/lazyview`) is one value and one document:
there is no sidecar to add and no right to grant. lazyview is a *client* of your collector, and the
chart's NetworkPolicy restricts ingress only (`policyTypes: Ingress`), so egress to a collector needs
no new rule.

`otel.enabled: true` sets `OTEL_CONFIG_FILE` on both containers and projects the file read-only at
`otel.mountPath` (`/etc/lazyview/otel/config.yaml` by default; `otel.fileName` and `otel.key` are
values, and the content is JSON whatever name it is mounted under). With the value off — the default
— the pods get no such variable at all, no volume and no telemetry path initialised: **an unset
`OTEL_CONFIG_FILE` is the contract for "telemetry off"**. The chart ships a recommended starting
document at `deploy/helm/lazyview/files/otel-config.example.json` — JSON in the standard
declarative-config model, and the reader's own golden test fixture, so the file you deploy is the
file CI checks. Turn it on with:

```sh
helm install lazyview deploy/helm/lazyview \
  --set image.tag=0.2.0 \
  --set otel.enabled=true \
  --set-file otel.config=deploy/helm/lazyview/files/otel-config.example.json
```

or keep the document outside the chart and name it with `otel.existingConfigMap` /
`otel.existingSecret` (the latter when the file carries an exporter header: header values are
credentials). The collector's address, the sampled share and the resource identity all live inside
the file; what the pod's own environment carries is what the file substitutes:

```yaml
otel:
  enabled: true
extraEnv:
  - name: POD_NAME
    valueFrom:
      fieldRef:
        fieldPath: metadata.name
  - name: OTEL_RESOURCE_ATTRIBUTES
    value: >-
      service.name=lazyview,service.instance.id=$(POD_NAME),deployment.environment.name=production
  - name: OTEL_EXPORTER_OTLP_ENDPOINT
    value: http://otel-collector.observability.svc.cluster.local:4317
```

`POD_NAME` must come first in the list: `$(POD_NAME)` is expanded by kubelet from the variables
defined before it, and the pod name is unique per replica, so the active pod and its standby are told
apart in the backend. `OTEL_EXPORTER_OTLP_ENDPOINT` reaches the export only through the file's
`${OTEL_EXPORTER_OTLP_ENDPOINT:-http://localhost:4317}`: with the file set, no other `OTEL_*` variable
is consulted directly.

* The keys the file understands, the `${…}` substitution rules and the rule that no span carries a
  row value: [configuration → OpenTelemetry](configuration.md#opentelemetry). Off (the default) costs
  nothing: no provider and no exporter exist in the process at all.
* **OTLP/gRPC only** (4317 by default), and **in the clear**. A file that asks for `otlp_http` or
  `otlp_http/json`, a non-gRPC protocol, or the `certificate`, `client_key` or `client_certificate`
  options is refused with one `WARN` and telemetry stays off rather than exporting over a second HTTP
  stack. The published service build enables gRPC but not the exporter's TLS, `gzip-tonic` or
  `zstd-tonic` features: an `https://` endpoint or `compression: gzip`/`zstd` fails exporter
  construction, so telemetry stays off with a `WARN`. An unknown compression name is warned about
  and exports uncompressed. Use a plaintext `http://` endpoint (or `insecure: true`) and terminate
  TLS at the collector.
* `service.instance.id` comes from the file — normally `attributes_list: ${OTEL_RESOURCE_ATTRIBUTES}`,
  which is where the operator puts the pod's own identity. lazyview does not put its
  `LAZYVIEW_INSTANCE_ID` on any span or resource: that variable names the saved position row, the
  named lock and the fence counter. `lazyview.epoch.takeover` still marks the moment the fencing epoch
  moved to a replica (see [rollouts, drains and standby](#rollouts-drains-and-standby)).
* No collector ships with the chart: point the endpoint at the cluster's own (the OpenTelemetry
  Operator, or a collector Deployment of yours). The endpoint in the file is the whole wiring.
* A collector that is away costs a `WARN` at most once a minute: it never blocks a flush, a probe or a
  rollout, and the last spans are flushed on exit within 3 s. `/metrics` and the chart's Prometheus
  objects (`prometheus.enabled`) are unchanged and do not depend on telemetry being on.

Whatever else renders your pod spec (`deploy/k8s/base` and an overlay, or anything else), the contract
is the same two ingredients: the file's bytes at some path, and `OTEL_CONFIG_FILE` naming that path.
The chart is the path of record; these lines are what it does.

## Metrics

`lazyview-metrics` also publishes pods that are not ready, so standbys and pods that are still
building get scraped too. All metrics are listed in [operations](operations.md#metrics).

`lazyview_binlog_disconnected_seconds` only counts for an instance that has streamed before; it
is 0 on a standby and before the first connect. `lazyview_liveness_limit_seconds` is the
heartbeat age at which `/livez` fails (larger while booting).

The chart's Prometheus objects (`prometheus.enabled`) scrape every pod every 30 s. Their alerts
group by namespace and job (the metrics Service, whose name follows the release), so several
deployments are told apart. They fire when:

* pods exist but none can be scraped for 10 minutes (`LazyviewDown`);
* the Deployment has no available pod for 10 minutes, e.g. unschedulable pods
  (`LazyviewUnavailable`, needs kube-state-metrics);
* Prometheus scrapes no lazyview target anywhere in the cluster (`LazyviewNotScraped`);
* no pod streams the binlog for 10 minutes (`LazyviewNotStreaming`);
* views are in error for 15 minutes (`LazyviewViewsInError`);
* views have had no live table for 2 h (`LazyviewViewsNotLive`);
* a view fails every refresh attempt yet keeps its live version and shows `ready`, for longer
  than the retry backoff can explain (`lazyview_view_refresh_failures >= 3` for 2 min,
  `LazyviewRefreshFailing`; from the third failure `_lazyview_state.last_error` names the reason);
* the instance-wide backstop for that: `lazyview_refresh_errors_total` keeps rising across two
  30-minute windows (`LazyviewRefreshErrors`);
* a view lags its source while the stream runs — `lazyview_view_source_lag_seconds` above 300 s
  for 10 min (`LazyviewViewBehindSource`; the threshold is a per-deployment value an overlay
  overrides together with the engine's cadence knobs);
* binlog reading keeps getting held by a building view's byte budget (`LazyviewBinlogReadingPaused`
  across two 30-minute windows; `LazyviewBinlogReadingStuck` at 2 h: a build that never gets
  applied holds the reader while `/livez` stays green);
* target lag-budget crossings are seen in a 30-minute window for 30 minutes
  (`increase(lazyview_lag_over_budget_total[30m]) > 0`, `for: 30m`; `LazyviewTargetBehind`);
* the applied position is more than 1,800 s old for 15 minutes while the stream is running and
  `increase(lazyview_rows_seen_total[30m]) > 0` (`LazyviewPositionStandsStill`);
* views exist but the per-view freshness series is gone for 15 minutes, which blinds every rule
  above (`LazyviewViewMetricAbsent`); an instance with no definitions at all publishes no per-view
  series and stays quiet;
* the reader is stuck on one undecodable event: more than three of those rounds in 5 minutes,
  sustained 2 minutes (`lazyview_stream_reconnect_undecodable_total`; `LazyviewStreamUndecodable`)
  — the position stops moving while the loop is alive and `/livez` stays green, and the ERROR line
  names the event's kind, table and position once per position.

kube-prometheus-stack only picks up ServiceMonitors that carry its `release: <name>` label by
default. Add the label, or set `serviceMonitorSelectorNilUsesHelmValues=false`.

To render the objects (the Prometheus Operator CRDs must exist, or the install fails):

```sh
helm install lazyview deploy/helm/lazyview -n lazyview --set image.tag=0.2.0 --set prometheus.enabled=true
```

Validate changed manifests offline (`scripts/helm-render-check.sh` is the CI gate: `helm lint
--strict` plus `helm template` with the chart's contract assertions; the second line needs
`kubeconform`):

```sh
scripts/helm-render-check.sh
helm template lazyview deploy/helm/lazyview | kubeconform -strict -summary
```

A gated `/metrics` needs the token in the ServiceMonitor. The chart renders its ServiceMonitor
without an `authorization:` block and has no value to add one, so keep
`prometheus.serviceMonitor.enabled=false` and manage the ServiceMonitor yourself:

```yaml
spec:
  endpoints:
    - port: http
      path: /metrics
      interval: 30s
      scrapeTimeout: 10s
      authorization:
        type: Bearer
        credentials:
          name: lazyview-scrape-token
          key: token
```

```sh
kubectl -n <prometheus-namespace> create secret generic lazyview-scrape-token \
  --from-literal=token="$(kubectl -n lazyview get secret lazyview-files \
     -o jsonpath='{.data.lazyview_health_token}' | base64 -d)"
```

The chart's NetworkPolicy (`networkPolicy.enabled`) already allows the Prometheus namespace to
reach 8080 (its `allowFromNamespaces` default is the namespace labelled
`kubernetes.io/metadata.name: monitoring`); the token changes nothing about it. Keep `/metrics`
gated even though the policy limits who can connect: a policy is a network fact, a token is an
identity.
