package io.flinkportal.mcp

import io.flinkportal.discovery.ClusterKey
import io.flinkportal.discovery.ClusterRegistry
import io.flinkportal.discovery.ResolvedCluster
import io.flinkportal.proxy.HttpUpstreamTransport
import java.time.Instant
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit
import org.springframework.ai.mcp.annotation.McpTool
import org.springframework.ai.mcp.annotation.McpToolParam
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.stereotype.Component
import tools.jackson.databind.JsonNode

@Component
@ConditionalOnProperty(prefix = "portal.mcp", name = ["enabled"], havingValue = "true")
class FlinkMcpTools(
    private val registry: ClusterRegistry,
    private val transport: HttpUpstreamTransport,
) {
    private val requests = Semaphore(4)

    @McpTool(
        name = "list_flink_jobs",
        description =
            "List discovered Flink clusters and their jobs, including namespace, cluster name, job ID and state.",
        annotations = McpTool.McpAnnotations(readOnlyHint = true),
    )
    fun listJobs(): Map<String, Any?> {
        val snapshot = registry.current()
        check(snapshot.ready) { "Flink discovery is unavailable" }
        return mapOf(
            "observedAt" to snapshot.observedAt?.toString(),
            "clusters" to
                snapshot.clusters.map { cluster ->
                    clusterContext(cluster) +
                        mapOf("unavailableReason" to cluster.reason, "jobs" to cluster.jobs)
                },
        )
    }

    @McpTool(
        name = "get_job_health",
        description =
            "Read live per-vertex parallelism, busy, backpressure and data skew percentages for a Flink job. Null is unavailable. Returns up to 32 vertices per call.",
        annotations = McpTool.McpAnnotations(readOnlyHint = true),
    )
    fun jobHealth(
        namespace: String,
        cluster: String,
        jobId: String,
        @McpToolParam(description = "Zero-based vertex offset, starting at 0.", required = false)
        vertexOffset: Int?,
    ): Map<String, Any?> =
        read(namespace, cluster) { source, deadline ->
            require(flinkId.matches(jobId)) { "Invalid Flink job ID" }
            val offset = vertexOffset ?: 0
            require(offset >= 0) { "Vertex offset must be non-negative" }
            val path = "/jobs/$jobId"
            val details = required(source, path, deadline)
            val vertices = details.path("vertices")
            check(vertices.isArray) { "Flink job vertices are unavailable" }
            val page = vertices.values().drop(offset).take(vertexPageSize)
            val sampled = mutableListOf<Map<String, Any?>>()
            val version = source.flink.version.removePrefix("v").split('_', '.')
            val major = version.firstOrNull()?.toIntOrNull() ?: 0
            val minor = version.getOrNull(1)?.toIntOrNull() ?: 0
            val aggregation = if (major > 1 || (major == 1 && minor >= 20)) "max,skew" else "max"
            for (vertex in page) {
                if (System.nanoTime() >= deadline) break
                val id = vertex.path("id").stringValue("")
                val state = vertex.path("status").stringValue()
                val metrics =
                    if (flinkId.matches(id) && state != "FINISHED") {
                        optional(
                            source,
                            "$path/vertices/$id/subtasks/metrics",
                            deadline,
                            "get=$busyMetric,$backpressureMetric,$inputMetric&agg=$aggregation",
                        )
                    } else null
                if (metrics == null && System.nanoTime() >= deadline) break
                val byMetric =
                    metrics
                        ?.takeIf { it.isArray }
                        ?.values()
                        .orEmpty()
                        .associateBy { it.path("id").stringValue("") }
                sampled +=
                    mapOf(
                        "vertexId" to id,
                        "name" to vertex.get("name")?.stringValue(),
                        "state" to state,
                        "parallelism" to vertex.get("parallelism"),
                        "busyPct" to timePercent(byMetric[busyMetric]),
                        "backpressurePct" to timePercent(byMetric[backpressureMetric]),
                        "dataSkewPct" to
                            byMetric[inputMetric]?.path("skew")?.asDouble(Double.NaN)?.takeIf {
                                it.isFinite() && it in 0.0..100.0
                            },
                    )
            }
            check(page.isEmpty() || sampled.isNotEmpty()) {
                "Flink vertex metrics timed out before any vertex was returned. Retry this page later."
            }
            clusterContext(source) +
                mapOf(
                    "jobId" to jobId,
                    "state" to details.get("state")?.stringValue(),
                    "observedAt" to Instant.now().toString(),
                    "vertices" to sampled,
                    "partial" to (sampled.size < page.size),
                    "nextVertexOffset" to (offset + sampled.size).takeIf { it < vertices.size() },
                )
        }

    @McpTool(
        name = "get_job_checkpoints",
        description =
            "Read checkpoint counts and the latest successful and failed checkpoints for a job. Times are epoch milliseconds, duration is milliseconds and size is bytes.",
        annotations = McpTool.McpAnnotations(readOnlyHint = true),
    )
    fun checkpoints(namespace: String, cluster: String, jobId: String): Map<String, Any?> =
        read(namespace, cluster) { source, deadline ->
            require(flinkId.matches(jobId)) { "Invalid Flink job ID" }
            val data = required(source, "/jobs/$jobId/checkpoints", deadline)
            fun latest(kind: String): Map<String, JsonNode?>? {
                val entry = data.path("latest").path(kind)
                if (!entry.isObject) return null
                return listOf(
                        "id",
                        "status",
                        "trigger_timestamp",
                        "latest_ack_timestamp",
                        "failure_timestamp",
                        "end_to_end_duration",
                        "state_size",
                        "checkpointed_size",
                    )
                    .associateWith { entry.get(it) }
            }
            clusterContext(source) +
                mapOf(
                    "jobId" to jobId,
                    "counts" to data.get("counts"),
                    "latestCompleted" to latest("completed"),
                    "latestFailed" to latest("failed"),
                )
        }

    @McpTool(
        name = "get_vertex_backpressure",
        description =
            "Read the Flink backpressure sample for a vertex and each subtask. Ratios are returned as percentages. Use get_job_health to discover vertex IDs.",
        annotations = McpTool.McpAnnotations(readOnlyHint = true),
    )
    fun backpressure(
        namespace: String,
        cluster: String,
        jobId: String,
        vertexId: String,
    ): Map<String, Any?> =
        read(namespace, cluster) { source, deadline ->
            require(flinkId.matches(jobId) && flinkId.matches(vertexId)) {
                "Invalid Flink job or vertex ID"
            }
            val data = required(source, "/jobs/$jobId/vertices/$vertexId/backpressure", deadline)
            fun percent(task: JsonNode, key: String) =
                task.path(key).asDouble(Double.NaN).takeIf { it in 0.0..1.0 }?.times(100)
            clusterContext(source) +
                mapOf(
                    "jobId" to jobId,
                    "vertexId" to vertexId,
                    "status" to data.get("status"),
                    "level" to data.get("backpressureLevel"),
                    "sampleTimeEpochMs" to data.get("end-timestamp"),
                    "subtasks" to
                        data.path("subtasks").values().map { task ->
                            mapOf(
                                "subtask" to task.get("subtask"),
                                "level" to task.get("backpressureLevel"),
                                "busyPct" to percent(task, "busyRatio"),
                                "idlePct" to percent(task, "idleRatio"),
                                "backpressurePct" to percent(task, "ratio"),
                            )
                        },
                )
        }

    @McpTool(
        name = "get_jobmanager",
        description =
            "Read cluster-wide JobManager resources and live JVM CPU, heap, non-heap, threads, and GC metrics.",
        annotations = McpTool.McpAnnotations(readOnlyHint = true),
    )
    fun jobManager(namespace: String, cluster: String): Map<String, Any?> =
        read(namespace, cluster) { source, deadline ->
            clusterContext(source) +
                mapOf(
                    "scope" to "cluster",
                    "resources" to source.flink.jobManager,
                    "metrics" to jvmMetrics(source, "/jobmanager/metrics", deadline),
                )
        }

    @McpTool(
        name = "list_taskmanagers",
        description =
            "List TaskManagers for a Flink cluster, with slot usage and memory configuration.",
        annotations = McpTool.McpAnnotations(readOnlyHint = true),
    )
    fun taskManagers(namespace: String, cluster: String): Map<String, Any?> =
        read(namespace, cluster) { source, deadline ->
            val workers = required(source, "/taskmanagers", deadline).path("taskmanagers")
            check(workers.isArray) { "Flink TaskManager list is unavailable" }
            clusterContext(source) +
                mapOf(
                    "scope" to "cluster",
                    "resources" to source.flink.taskManager,
                    "taskManagers" to workers.values().map(::taskManagerInfo),
                )
        }

    @McpTool(
        name = "get_taskmanager",
        description =
            "Read TaskManager slot usage, memory configuration and JVM metrics. Discover the ID with list_taskmanagers.",
        annotations = McpTool.McpAnnotations(readOnlyHint = true),
    )
    fun taskManager(namespace: String, cluster: String, taskManagerId: String): Map<String, Any?> =
        read(namespace, cluster) { source, deadline ->
            require(managerId.matches(taskManagerId)) { "Invalid TaskManager ID" }
            val path = "/taskmanagers/$taskManagerId"
            val worker = required(source, path, deadline)
            clusterContext(source) +
                mapOf(
                    "scope" to "cluster",
                    "taskManager" to taskManagerInfo(worker),
                    "metrics" to jvmMetrics(source, "$path/metrics", deadline),
                )
        }

    private fun clusterContext(cluster: ResolvedCluster): Map<String, Any?> =
        mapOf(
            "namespace" to cluster.key.namespace,
            "cluster" to cluster.key.name,
            "mode" to cluster.flink.mode,
            "flinkVersion" to cluster.flink.version,
        )

    private fun taskManagerInfo(worker: JsonNode): Map<String, Any?> =
        mapOf(
            "id" to worker.path("id").stringValue(),
            "totalSlots" to worker.get("slotsNumber"),
            "freeSlots" to worker.get("freeSlots"),
            "hardware" to worker.get("hardware"),
            "memoryConfiguration" to worker.get("memoryConfiguration"),
        )

    private fun jvmMetrics(
        cluster: ResolvedCluster,
        path: String,
        deadline: Long,
    ): Map<String, Double?> {
        val metrics = required(cluster, path, deadline, "get=${jvmMetricIds.joinToString(",")}")
        check(metrics.isArray) { "Flink JVM metrics are unavailable" }
        val values = metrics.values().associateBy { it.path("id").stringValue("") }
        return jvmMetricIds.associateWith {
            values[it]?.path("value")?.asDouble(Double.NaN)?.takeIf { value ->
                value.isFinite() && value >= 0
            }
        }
    }

    private fun timePercent(metric: JsonNode?): Long? =
        metric
            ?.path("max")
            ?.asDouble(Double.NaN)
            ?.takeIf { it.isFinite() && it >= 0 }
            ?.let { Math.round(it / 10).coerceAtMost(100) }

    private fun <T> read(namespace: String, name: String, action: (ResolvedCluster, Long) -> T): T {
        require(requests.tryAcquire()) { "Too many concurrent Flink MCP reads" }
        try {
            val snapshot = registry.current()
            check(snapshot.ready) { "Flink discovery is unavailable" }
            val key = ClusterKey(namespace, name)
            val target =
                requireNotNull(snapshot.clusters.find { it.key == key }) {
                    "Flink cluster not found"
                }
            check(target.reason == null && target.service != null) {
                "Flink REST is unavailable for this cluster"
            }
            return action(target, System.nanoTime() + TimeUnit.SECONDS.toNanos(8))
        } finally {
            requests.release()
        }
    }

    private fun required(
        source: ResolvedCluster,
        path: String,
        deadline: Long,
        query: String? = null,
    ): JsonNode =
        checkNotNull(optional(source, path, deadline, query)) {
            "Requested Flink REST data is unavailable"
        }

    private fun optional(
        source: ResolvedCluster,
        path: String,
        deadline: Long,
        query: String?,
    ): JsonNode? {
        if (System.nanoTime() >= deadline) return null
        return try {
            transport.readJson(source, path, deadline, query)
        } catch (exception: InterruptedException) {
            Thread.currentThread().interrupt()
            throw exception
        } catch (_: Exception) {
            null
        }
    }

    private companion object {
        const val vertexPageSize = 32
        const val busyMetric = "busyTimeMsPerSecond"
        const val backpressureMetric = "backPressuredTimeMsPerSecond"
        const val inputMetric = "numRecordsInPerSecond"
        val flinkId = Regex("[0-9a-fA-F]{32}")
        val managerId = Regex("[A-Za-z0-9_-][A-Za-z0-9_.:-]{0,254}")
        val jvmMetricIds =
            listOf(
                "Status.JVM.CPU.Load",
                "Status.JVM.Memory.Heap.Used",
                "Status.JVM.Memory.Heap.Max",
                "Status.JVM.Memory.NonHeap.Used",
                "Status.JVM.Threads.Count",
                "Status.JVM.GarbageCollector.All.Count",
                "Status.JVM.GarbageCollector.All.Time",
            )
    }
}
