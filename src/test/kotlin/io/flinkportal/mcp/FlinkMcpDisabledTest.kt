package io.flinkportal.mcp

import io.flinkportal.discovery.ClusterRegistry
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import kotlin.test.Test
import kotlin.test.assertEquals
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.test.context.bean.override.mockito.MockitoBean

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class FlinkMcpDisabledTest {
    @LocalServerPort private var port: Int = 0
    @MockitoBean private lateinit var registry: ClusterRegistry

    @Test
    fun `endpoint is absent with the default configuration`() {
        val request =
            HttpRequest.newBuilder(URI("http://127.0.0.1:$port/mcp"))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json, text/event-stream")
                .POST(
                    HttpRequest.BodyPublishers.ofString(
                        """{"jsonrpc":"2.0","id":1,"method":"tools/list"}"""
                    )
                )
                .build()
        HttpClient.newHttpClient().use {
            assertEquals(404, it.send(request, HttpResponse.BodyHandlers.discarding()).statusCode())
        }
    }
}
