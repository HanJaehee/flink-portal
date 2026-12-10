# Flink Portal

Discover Flink clusters across Kubernetes namespaces and open their existing
Flink Web UIs through a single portal. One Portal endpoint serves every
discovered cluster, with optional monitoring for the Flink Kubernetes Operator.

Built with Kotlin, Spring Boot MVC, and the Fabric8 Kubernetes client.

## Flink version compatibility

The table lists the exact Flink runtime versions tested on Kubernetes with
Flink Kubernetes Operator **1.16.1**. As of December 10, 2026, 2.3.1 is the
latest stable Flink release. [Apache Flink releases and Operator compatibility](https://flink.apache.org/downloads/)

| Flink runtime | Portal verification |
| --- | --- |
| 2.3.1 | A running Application job was discovered through Portal. The proxy served the Flink dashboard and reported version 2.3.1. All seven read-only MCP tools returned results for this cluster. |
| 2.3.0 | Application and Session deployments verified on Kubernetes, including job discovery, UI proxying and MCP reads. |
| 2.2.2, 2.1.3, 2.0.2 | On each version, Portal discovered a running Application job, served its Flink dashboard and reported the exact runtime version through the proxy. All seven MCP tools returned results, including numeric busy, backpressure and data skew percentages. |
| 1.20.6 (LTS) | Verified Application job discovery, the proxied Flink dashboard and all seven MCP tools. Job health returned numeric busy, backpressure and data skew percentages. |
| 1.19.3 | Verified the same Application job and dashboard checks and all seven MCP tools. Job health returned numeric busy and backpressure percentages. Data skew was `null` on every sampled vertex. |

## Clusters

The screenshots below show the Portal UI with synthetic example data.

![Flink Portal Clusters tab with search, job status filters, and deployment cards](assets/screenshots/clusters.jpg)

- **Discover application and session clusters.** Portal finds `FlinkDeployment`
  resources in the configured namespaces and matches each REST Service using
  Kubernetes ownership. Deployments with the same name in different namespaces
  appear separately.
- **Find a job.** Search by cluster, namespace, job name or job ID, then narrow
  the list by namespace and job state. Session clusters can show several jobs
  and match more than one state. Job details include parallelism and start time.
- **Check availability and resources.** Cards show the Flink version, image,
  ready manager counts, and configured CPU and memory requests and limits.
  Suspended deployments stay visible, with UI reachability shown separately
  from job state.
- **Open Flink directly from the card.** Use **Open UI**, **Metrics**, or **Logs**
  for the existing Flink dashboard and JobManager views. **Job details** opens
  the current Application job when its ID is available. The browser reaches
  these views through Portal's read-only proxy.

## Operators

![Flink Portal Operators tab with Operator health and live FlinkDeployment status](assets/screenshots/operators.jpg)

The optional Operators tab shows Operator versions, images, ready replicas and
Pod restarts. **Deployment status** shows the lifecycle, reconciliation state,
JobManager readiness, and the last observed Application job state. It also
highlights pending spec changes and errors. Kubernetes watches push changes to
the screen, and **Recent events** shows the events Kubernetes still retains.

In **Operator logs**, pick a Pod and container, then **Load snapshot** or
**Start live logs**. Filter by text such as `namespace/deployment`, pause the
stream, or turn off auto-scroll to inspect a line. Live logs keep the newest
256 KiB in the browser. Portal reads logs and events from Kubernetes as needed.

Operator monitoring is off by default. Set `portal.operatorMonitor.enabled=true`
and list your Operator namespaces in `portal.operatorMonitor.namespaces`.
For local runs, set `PORTAL_OPERATOR_MONITOR_ENABLED=true` and
`PORTAL_OPERATOR_NAMESPACES=flink-operator`. See the [chart guide](charts/flink-portal/README.md#operator-monitor-optional)
for permissions and streaming limits.

Use your existing Flink Operator workflow to submit, cancel, or upgrade jobs.

## Run locally

Install a Java 21 JDK and configure `JAVA_HOME`. The Gradle wrapper is included.
Your kubeconfig context must have the discovery permissions described below and
`get` on the Kubernetes `services/proxy` subresource.

```sh
./gradlew check bootJar
node --test src/test/*.test.mjs # Node.js 22+
export KUBECONFIG="$HOME/.kube/config"
export PORTAL_KUBE_CONTEXT=my-context
export PORTAL_NAMESPACES=team-a,team-b
./gradlew bootRun
```

Open <http://127.0.0.1:8080/>. Local mode uses the Kubernetes API's authenticated
Service proxy, so the laptop does not need access to Service/pod CIDRs or a separate
port forward for every cluster. kubeconfig credentials remain on the server.

The discovery loop first reads the configured namespaces, checks ownership and
ready EndpointSlices, then probes the Flink REST endpoint. An initial discovery
may take a few seconds. A missing CRD, forbidden API request, or API connection
failure is shown as an error and returns 503 from `/readyz`.

## Configuration

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `PORTAL_NAMESPACES` | `default` | Comma-separated namespaces; explicit `*` watches all namespaces. |
| `PORTAL_KUBE_CONTEXT` | kubeconfig current context | Local context selection. |
| `KUBECONFIG` | Fabric8 standard lookup | Path to local kubeconfig; not needed in-cluster. |
| `PORTAL_TRANSPORT` | `auto` | `direct`, `api-server`, or `auto`. |
| `PORTAL_BIND_ADDRESS` | `127.0.0.1` | Bind interface; Helm deployment uses `0.0.0.0`. |
| `PORT` | `8080` | HTTP port. |
| `PORTAL_REFRESH_MS` | `5000` | Backend discovery interval in milliseconds. |
| `PORTAL_OPERATOR_MONITOR_ENABLED` | `false` | Enable Operator health, deployment status, events, and logs. |
| `PORTAL_OPERATOR_NAMESPACES` | `flink-operator` | Comma-separated namespaces containing Operator Deployments. |

`auto` chooses direct Service access when in-cluster credentials are available
(`KUBERNETES_SERVICE_HOST` is set and `KUBECONFIG` is not), otherwise API-server
proxy access. A direct target uses the discovered Service and REST port in its
namespace. API-server TLS and credential handling reuse Fabric8's authenticated
transport, with automatic redirects disabled. Browser Authorization/Cookie
headers are never forwarded to an upstream, and upstream cookies are discarded.

Discovery results expire after 30 seconds; API failures invalidate routing
immediately while the last list remains visible. Each REST probe has a bounded
deadline with at most four probes at once. Streams are passed through in chunks,
with a 30-second request/header timeout and a separate 30-second body idle timeout
that closes stalled responses. Continuously flowing responses are streamed without
whole-body buffering. Servlet requests use Java 21 virtual threads; proxy reads
and writes are synchronous and close the upstream on completion or write failure.
The browser refreshes the list every five seconds independently of the backend interval.

## Flink MCP (optional)

Enable the read-only MCP endpoint with `PORTAL_MCP_ENABLED=true` and
`PORTAL_MCP_TOKEN` set to a random bearer token of at least 32 printable
characters without spaces. In Kubernetes, use the
[Helm values and an existing Secret](charts/flink-portal/README.md#flink-mcp-optional).
Connect a native MCP client to `/mcp` using Streamable HTTP and send the token
with every request as an `Authorization: Bearer` header.

| Tool | What it reads |
| --- | --- |
| `list_flink_jobs` | Clusters and jobs in the configured discovery namespaces |
| `get_job_health` | Job state, vertex parallelism, busy, backpressure and data skew percentages |
| `get_job_checkpoints` | Job checkpoint counts, latest completion and failure |
| `get_vertex_backpressure` | Sample time and per-subtask busy, idle and backpressure percentages |
| `get_jobmanager` | Configured resources and live JVM CPU, memory, thread and GC metrics |
| `list_taskmanagers` | TaskManagers, slots and memory configuration |
| `get_taskmanager` | A TaskManager's resources and JVM metrics |

Busy and backpressure use the maximum subtask value, rounded to whole
percentages as in the Flink graph. Flink 1.20 and later report skew for
`numRecordsInPerSecond`. Missing metrics are `null`. Fetch any additional
vertices using the returned `nextVertexOffset`. If `partial` is true, the time
budget expired and the offset identifies the first unreturned vertex. If the first vertex times out, the tool returns a retryable
error. JobManager and TaskManager
metrics describe the cluster and are shared by jobs in a session cluster.
JVM CPU load is a ratio, memory metrics are in bytes, and GC time is in
milliseconds.

## Deploy in Kubernetes with Helm

The reusable chart is in [`charts/flink-portal`](charts/flink-portal/README.md).
The chart defaults to [`hindsighta/flink-portal:0.4.0`](https://hub.docker.com/r/hindsighta/flink-portal)
(full reference: `docker.io/hindsighta/flink-portal:0.4.0`). Release images support
linux/amd64 and linux/arm64 and are published publicly by the release workflow.
Wait for successful publication before installing a new release version.

```sh
docker pull hindsighta/flink-portal:0.4.0
helm upgrade --install flink-portal charts/flink-portal \
  --namespace flink-portal --create-namespace \
  --set 'portal.namespaces={team-a,team-b}' \
  --wait --timeout 5m
kubectl -n flink-portal port-forward service/flink-portal 18090:8080
```

Open <http://127.0.0.1:18090/>. Target namespaces must already exist. Helm creates
read-only Roles/RoleBindings in each configured namespace for the Portal
ServiceAccount and explicitly selects direct internal Flink Service access.
If you override the image with a private image, provide `imagePullSecrets`.
Registry credentials remain in separately provisioned Kubernetes Secrets.

The chart defaults to the public release image above. The ClusterIP Service is
the single entry point. Enable the optional
root-path Ingress for access through your controller; see the chart README for
values, TLS and cleanup. No per-Flink Ingress or ExternalName Service is needed.

### Access boundary

The portal does not provide built-in login or per-user Kubernetes authorization.
Every person who can reach an instance can read the namespaces that instance is
configured and permitted to expose. Use your existing ingress authentication,
network controls, or a local port forward. Flink's UI/API can reveal job config,
logs, and data; namespace selection is an instance-wide visibility boundary.

The Flink proxy accepts GET and HEAD requests and blocks legacy GET routes for
job termination and uploaded-JAR plan execution.

Discovery permissions are `get/list/watch` on:

- `flink.apache.org/flinkdeployments`
- core `services` and `pods`
- `apps/deployments`
- `discovery.k8s.io/endpointslices`

The normal Helm direct-mode deployment has no `services/proxy` permission. For local
or explicit `api-server` mode, additionally grant `get` on `services/proxy` in each
configured namespace. Granting `*` discovery scope requires appropriately scoped
ClusterRole bindings; it is not implied by the namespaced chart.

## Availability and troubleshooting

| State | Meaning |
| --- | --- |
| Available | Verified Service ownership, ready EndpointSlice and reachable REST API. |
| Suspended | The CR is suspended and its REST endpoint is unavailable. |
| Starting / Waiting for endpoints | Service or ready endpoints are not present yet. |
| Temporarily unavailable | REST endpoint did not respond successfully to a probe. |
| Service conflict | More than one eligible non-conventional REST Service was found. |
| Discovery unavailable | Kubernetes API discovery failed or its snapshot expired. |

The portal reads `/jobs/overview` once per cluster during each refresh to obtain
availability and all job IDs, names and current states together. This includes
all jobs retained by an application or session cluster, with job-name/ID search.
An empty jobs array means a healthy cluster with no jobs. Reads are bounded to
2.5 seconds and 4 MiB; failed reads or expired discovery display status as
unavailable instead of reusing old job states. Operator state is a separately
labeled fallback when live status is unavailable.

A failed Flink job can still have a working JobManager UI, so job state and UI
availability are shown separately. An offline cluster URL returns an explanatory
503 page. Deleting the CR removes it on the next successful refresh. A CR with
the same name but a new UID cannot inherit the previous deployment's Service.

For connection failures, check your kubeconfig context and `services/proxy`
permission in local mode, or RBAC and Service connectivity in direct mode. For
missing clusters, check namespace selection, the Operator CRD and the resource's
ownership chain. Supported REST Services have native Flink labels and a named
`rest` port; arbitrary standalone services and ExternalName targets are excluded.

Encoded path traversal and encoded separators are rejected. Job mutation methods
are intentionally rejected with HTTP 405. Flink's legacy GET `yarn-cancel` and
`yarn-stop` actions, and GET `jars/<id>/plan` (which runs a JAR entrypoint to produce
its plan), return HTTP 403, including versioned and percent-encoded equivalents.
Portal URLs end with `/` so Flink's
relative resources resolve under the cluster prefix. Expected offline requests
do not generate per-request warning logs.

## Development

```sh
./gradlew test
./gradlew formatKotlin
./gradlew check bootJar
node --test src/test/*.test.mjs # Node.js 22+
```

Tests cover namespace isolation, ownership and UID replacement, EndpointSlice
readiness, API errors/pagination, snapshot expiry/concurrent reads, proxy header
filtering, redirect handling, credentials, streaming cancellation, and API output.
See [Flink version compatibility](#flink-version-compatibility) for real-cluster coverage.

Personal kubeconfig files, demo deployment manifests and local verification
settings are intentionally excluded from this repository.

## Displayed metadata

The image and per-instance JobManager/TaskManager CPU and memory requests/limits
come from `FlinkDeployment.spec`. Legacy singular `resource` fields and flat CPU/memory fields are shown as
requests. These are configured resources, not measured utilization. Missing
values display a dash. Resource quantities retain their configured units.

JM count uses ready replicas on the validated owner Deployment. TM count uses
ready, nonterminating native Flink Pods owned by that Deployment, filtered by
namespace, UID and labels. Counts and resource settings apply to the whole
cluster; session jobs share them. Pod reads require the read-only `pods`
permission included in the Helm chart.

Each job shows its REST `start-time`, formatted with a timezone. Optional job
REST details supply actual vertex parallelism, displayed as one value or a
min–max range when vertices differ. At most four detail requests run concurrently
within the existing 2.5-second status budget, with 4 MiB per response. Failure or
timeout of optional details leaves summary status available and parallelism
unknown. No previous details are reused as current information.

Clusters are displayed as responsive cards with namespace, application/session mode,
all retained jobs and manager resources. Job-status filter buttons combine with
search and namespace selection; a session cluster can match multiple statuses.
Unknown status does not reuse the last Operator state as a live job state.

Metrics and Logs open the JobManager metrics and log-file screens in the proxied
Flink UI. Application cards also offer Job details when the Operator's current
job ID matches a retained REST job. Completed jobs open the completed-job view.
Shortcuts are disabled while the UI or current application job is unavailable.

## CI and publishing

GitHub Actions runs Kotlin checks, JavaScript tests, Helm lint/render/package
checks, and a Docker build on pull requests and pushes to `main`. PR builds do
not publish images or charts and do not require registry secrets.

Pushing a stable `vMAJOR.MINOR.PATCH` tag publishes:

- `docker.io/hindsighta/flink-portal:MAJOR.MINOR.PATCH` for linux/amd64 and linux/arm64.
- `oci://ghcr.io/hanjaehee/charts/flink-portal`, using `Chart.yaml`'s chart version.

Before releasing, merge the workflows to `main` and configure the repository
Actions secret `DOCKERHUB_TOKEN` with a Docker Hub access token for `hindsighta`
that can push to `flink-portal`. GHCR uses the workflow's `GITHUB_TOKEN` with
`packages: write`; no separate GHCR token is needed. After the first chart
publication, set the `charts/flink-portal` package visibility to **Public** in
GitHub Packages to allow anonymous installs.

For each release, update `charts/flink-portal/Chart.yaml` with a new, unused chart
`version` and set `appVersion` to the application release version. Keep the default
image repository as `hindsighta/flink-portal` and `image.tag` empty (or set to that
same application version). For example, an app release `0.4.0` can use chart
`0.4.0` and `appVersion: "0.4.0"`. Commit and merge these changes before tagging:

```sh
git switch main
git pull --ff-only
git tag -a v0.4.0 -m 'Release 0.4.0'
git push origin v0.4.0
```

Publishing validates that the tagged commit belongs to `main`, the tag matches
`appVersion`, and the chart defaults to the image being published. It reruns CI,
pushes the image, then publishes the chart so it references an available image.
Only the versioned image tag is published; no `latest` tag or cluster deployment
is performed. Releases and chart versions are independent; use fresh versions
rather than overwriting published artifacts.

After successful publication and the package visibility change:

```sh
helm upgrade --install flink-portal oci://ghcr.io/hanjaehee/charts/flink-portal \
  --version 0.4.0 --namespace flink-portal --create-namespace \
  --set 'portal.namespaces={team-a,team-b}'
```

The example versions above describe a future release; this change does not create
a release tag or publish a new image/chart by itself. OCI publication does not
add Helm provenance signatures.
