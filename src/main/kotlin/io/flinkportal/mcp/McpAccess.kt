package io.flinkportal.mcp

import jakarta.servlet.FilterChain
import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletResponse
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.boot.web.servlet.FilterRegistrationBean
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.core.Ordered
import org.springframework.web.filter.OncePerRequestFilter

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "portal.mcp", name = ["enabled"], havingValue = "true")
class McpAccess {
    @Bean
    fun mcpAuthentication(
        @Value("\${portal.mcp.token}") token: String,
        @Value("\${spring.ai.mcp.server.streamable-http.mcp-endpoint}") endpoint: String,
    ): FilterRegistrationBean<OncePerRequestFilter> {
        require(token.length >= 32 && token.all { it in '!'..'~' }) {
            "PORTAL_MCP_TOKEN must be at least 32 printable ASCII characters without spaces"
        }
        require(endpoint.matches(Regex("/[A-Za-z0-9_-]+(/[A-Za-z0-9_-]+)*"))) {
            "Invalid MCP endpoint path"
        }
        val expected = digest(token)
        val filter =
            object : OncePerRequestFilter() {
                override fun doFilterInternal(
                    request: HttpServletRequest,
                    response: HttpServletResponse,
                    chain: FilterChain,
                ) {
                    response.setHeader("Cache-Control", "no-store")
                    // This endpoint is for native MCP clients and does not accept cross-origin
                    // requests.
                    if (request.getHeader("Origin") != null) {
                        response.status = HttpServletResponse.SC_FORBIDDEN
                        return
                    }
                    val auth = request.getHeader("Authorization")
                    val bearer =
                        auth?.takeIf { it.startsWith("Bearer ", ignoreCase = true) }?.substring(7)
                    if (bearer == null || !MessageDigest.isEqual(expected, digest(bearer))) {
                        response.setHeader("WWW-Authenticate", "Bearer")
                        response.status = HttpServletResponse.SC_UNAUTHORIZED
                        return
                    }
                    chain.doFilter(request, response)
                }
            }
        return FilterRegistrationBean<OncePerRequestFilter>(filter).apply {
            addUrlPatterns(endpoint, "$endpoint/*")
            order = Ordered.HIGHEST_PRECEDENCE
        }
    }

    private fun digest(value: String): ByteArray =
        MessageDigest.getInstance("SHA-256").digest(value.toByteArray(UTF_8))
}
