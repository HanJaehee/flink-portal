package io.flinkportal.mcp

import io.flinkportal.discovery.ClusterKey
import io.flinkportal.discovery.ClusterRegistry
import io.flinkportal.discovery.DiscoverySnapshot
import io.flinkportal.discovery.FlinkJob
import io.flinkportal.discovery.FlinkRecord
import io.flinkportal.discovery.ResolvedCluster
import io.flinkportal.discovery.ResolvedService
import io.flinkportal.discovery.RestPort
import io.flinkportal.proxy.HttpUpstreamTransport
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import org.mockito.Mockito
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.test.context.bean.override.mockito.MockitoBean
import tools.jackson.databind.json.JsonMapper

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties =
        [
            "portal.mcp.enabled=true",
            "spring.ai.mcp.server.streamable-http.mcp-endpoint=/custom/mcp",
            "portal.mcp.token=tests-only-bearer-token-123456789",
        ],
)
class FlinkMcpTest {
    @LocalServerPort private var port: Int = 0
    @MockitoBean private lateinit var registry: ClusterRegistry
    @MockitoBean private lateinit var transport: HttpUpstreamTransport
    private val mapper = JsonMapper.builder().build()

    @Test
    fun `only authorized requests discover the seven read only tools`() {
        val payload = """{"jsonrpc":"2.0","id":1,"method":"tools/list"}"""
        assertEquals(401, post(payload, token = null).statusCode())
        assertEquals(401, post(payload, token = "wrong").statusCode())
        assertEquals(403, post(payload, origin = "https://untrusted.example").statusCode())
        val response = post(payload)
        assertEquals(200, response.statusCode(), response.body())
        val tools = mapper.readTree(response.body()).path("result").path("tools").values()
        assertEquals(
            setOf(
                "list_flink_jobs",
                "get_job_health",
                "get_jobmanager",
                "list_taskmanagers",
                "get_taskmanager",
                "get_job_checkpoints",
                "get_vertex_backpressure",
            ),
            tools.map { it.path("name").asString() }.toSet(),
        )
        assertTrue(tools.all { it.path("annotations").path("readOnlyHint").asBoolean() })
    }

    @Test
    fun `health uses Flink aggregation and distinguishes zero and missing metrics`() {
        val cluster =
            ResolvedCluster(
                FlinkRecord(
                    ClusterKey("demo", "stream"),
                    "uid",
                    "RUNNING",
                    "v2_3",
                    false,
                    mode = "APPLICATION",
                ),
                ResolvedService("stream-rest", "svc", RestPort("rest", 8081, 8081)),
                null,
                listOf(FlinkJob(job, "Continuous job", "RUNNING")),
            )
        Mockito.`when`(registry.current())
            .thenReturn(DiscoverySnapshot(Instant.now(), listOf(cluster), null, true))
        upstream(
            cluster,
            "/jobs/$job",
            null,
            """{"state":"RUNNING","vertices":[{"id":"$vertex","name":"Source","parallelism":2,"status":"RUNNING"},{"id":"$finished","name":"Done","parallelism":1,"status":"FINISHED"}]}""",
        )
        upstream(
            cluster,
            "/jobs/$job/vertices/$vertex/subtasks/metrics",
            "get=busyTimeMsPerSecond,backPressuredTimeMsPerSecond,numRecordsInPerSecond&agg=max,skew",
            """[{"id":"busyTimeMsPerSecond","max":215.0},{"id":"backPressuredTimeMsPerSecond","max":0.0},{"id":"numRecordsInPerSecond","skew":54.0}]""",
        )
        val response =
            post(
                """{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"get_job_health","arguments":{"namespace":"demo","cluster":"stream","jobId":"$job"}}}"""
            )
        assertEquals(200, response.statusCode(), response.body())
        val result = mapper.readTree(response.body()).path("result")
        assertTrue(!result.path("isError").asBoolean(), response.body())
        val structured = result.path("structuredContent")
        val records =
            if (structured.isObject) structured
            else mapper.readTree(result.path("content").path(0).path("text").asString())
        val vertices = records.path("vertices")
        assertEquals(22.0, vertices.path(0).path("busyPct").asDouble())
        assertEquals(0.0, vertices.path(0).path("backpressurePct").asDouble())
        assertEquals(54.0, vertices.path(0).path("dataSkewPct").asDouble())
        assertTrue(vertices.path(1).path("busyPct").isNull, records.toString())
    }

    @Test
    fun `deadline returns first unobserved offset while missing metrics complete the page`() {
        val cluster =
            ResolvedCluster(
                FlinkRecord(ClusterKey("demo", "stream"), "uid", "RUNNING", "v1_19", false),
                ResolvedService("stream-rest", "svc", RestPort("rest", 8081, 8081)),
                null,
            )
        Mockito.`when`(registry.current())
            .thenReturn(DiscoverySnapshot(Instant.now(), listOf(cluster), null, true))
        upstream(
            cluster,
            "/jobs/$job",
            null,
            """{"vertices":[{"id":"$finished","status":"FINISHED"},{"id":"$vertex","status":"RUNNING"}]}""",
        )
        var attempts = 0
        val path = "/jobs/$job/vertices/$vertex/subtasks/metrics"
        Mockito.`when`(
                transport.readJson(
                    Mockito.eq(cluster) ?: cluster,
                    Mockito.eq(path) ?: path,
                    Mockito.anyLong(),
                    Mockito.eq(
                        "get=busyTimeMsPerSecond,backPressuredTimeMsPerSecond,numRecordsInPerSecond&agg=max"
                    ),
                )
            )
            .thenAnswer { invocation ->
                if (++attempts > 2)
                    return@thenAnswer mapper.readTree(
                        """[{"id":"busyTimeMsPerSecond","max":100}]"""
                    )
                val remaining = invocation.getArgument<Long>(2) - System.nanoTime()
                java.util.concurrent.TimeUnit.NANOSECONDS.sleep(remaining + 1_000_000)
                null
            }

        fun page(offset: Int, expectError: Boolean = false): tools.jackson.databind.JsonNode {
            val reply =
                post(
                    """{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"get_job_health","arguments":{"namespace":"demo","cluster":"stream","jobId":"$job","vertexOffset":$offset}}}"""
                )
            if (expectError) {
                val result = mapper.readTree(reply.body()).path("result")
                assertTrue(result.path("isError").asBoolean(), reply.body())
                return result
            }
            assertTrue(
                !mapper.readTree(reply.body()).path("result").path("isError").asBoolean(),
                reply.body(),
            )
            return mapper.readTree(
                mapper
                    .readTree(reply.body())
                    .path("result")
                    .path("content")
                    .path(0)
                    .path("text")
                    .asString()
            )
        }
        val first = page(0)
        assertTrue(first.path("partial").asBoolean())
        assertEquals(1, first.path("nextVertexOffset").asInt())
        assertEquals(1, first.path("vertices").size())
        page(1, expectError = true)
        val resumed = page(1)
        assertEquals(false, resumed.path("partial").asBoolean())
        assertTrue(resumed.path("nextVertexOffset").isNull)
        assertEquals(10, resumed.path("vertices").path(0).path("busyPct").asInt())
        assertTrue(resumed.path("vertices").path(0).path("dataSkewPct").isNull)
    }

    private fun upstream(cluster: ResolvedCluster, path: String, query: String?, json: String) {
        Mockito.`when`(
                transport.readJson(
                    Mockito.eq(cluster) ?: cluster,
                    Mockito.eq(path) ?: path,
                    Mockito.anyLong(),
                    Mockito.eq(query),
                )
            )
            .thenAnswer { mapper.readTree(json) }
    }

    private fun post(
        payload: String,
        token: String? = "tests-only-bearer-token-123456789",
        origin: String? = null,
    ): HttpResponse<String> {
        val req =
            HttpRequest.newBuilder(URI("http://127.0.0.1:$port/custom/mcp"))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json, text/event-stream")
        token?.let { req.header("Authorization", "Bearer $it") }
        origin?.let { req.header("Origin", it) }
        return HttpClient.newHttpClient().use {
            it.send(
                req.POST(HttpRequest.BodyPublishers.ofString(payload)).build(),
                HttpResponse.BodyHandlers.ofString(),
            )
        }
    }

    private companion object {
        const val job = "063e573098da4db4a3a0d8464830eaae"
        const val vertex = "63f4f6b147d745aeaa8404b21a3ddc29"
        const val finished = "bc764cd8ddf7a0cff126f51c16239658"
    }
}
