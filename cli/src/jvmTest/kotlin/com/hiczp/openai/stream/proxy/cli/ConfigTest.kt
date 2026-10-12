package com.hiczp.openai.stream.proxy.cli

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonArray
import java.nio.file.Files
import kotlin.test.*

class ConfigTest {
    private val json = Json { ignoreUnknownKeys = true }
    private val upstreamUrlA = "http" + "://a.com"
    private val upstreamUrlB = "http" + "://b.com"
    private val malformedJson = listOf("not", "json").joinToString(" ")

    @Test
    fun `parses config with multiple rules`() {
        val text = buildJsonObject {
            putJsonArray("rules") {
                add(buildJsonObject { put("listenPort", 8080); put("upstreamUrl", upstreamUrlA) })
                add(buildJsonObject { put("listenPort", 8081); put("upstreamUrl", upstreamUrlB) })
            }
        }.toString()
        val config = json.decodeFromString<ProxyConfig>(text)
        assertEquals(2, config.rules.size)
        assertEquals(8080, config.rules[0].listenPort)
        assertEquals(upstreamUrlA, config.rules[0].upstreamUrl)
        assertEquals(8081, config.rules[1].listenPort)
        assertEquals(upstreamUrlB, config.rules[1].upstreamUrl)
        assertEquals(600L, config.timeoutSeconds)
        assertFalse(config.rules[0].forceSseContentType)
        assertFalse(config.rules[1].forceSseContentType)
    }

    @Test
    fun `SSE content type override is configured per rule`() {
        val config = json.decodeFromString<ProxyConfig>(
            """{"rules":[{"listenPort":8080,"upstreamUrl":"https://chatgpt.com","forceSseContentType":true},
                {"listenPort":8081,"upstreamUrl":"https://api.openai.com","forceSseContentType":false}]}""",
        )
        assertTrue(config.rules[0].forceSseContentType)
        assertFalse(config.rules[1].forceSseContentType)
    }

    @Test
    fun `parses config with custom timeout`() {
        val text = buildJsonObject {
            put("timeoutSeconds", 300)
            putJsonArray("rules") {
                add(buildJsonObject { put("listenPort", 8080); put("upstreamUrl", upstreamUrlA) })
            }
        }.toString()
        val config = json.decodeFromString<ProxyConfig>(text)
        assertEquals(300L, config.timeoutSeconds)
        assertEquals(1, config.rules.size)
    }

    @Test
    fun `parses config with empty rules`() {
        val config = json.decodeFromString<ProxyConfig>(buildJsonObject { putJsonArray("rules") {} }.toString())
        assertTrue(config.rules.isEmpty())
    }

    @Test
    fun `throws on missing required field`() {
        assertFailsWith<Exception> {
            json.decodeFromString<ProxyConfig>(
                buildJsonObject {
                    putJsonArray("rules") {
                        add(buildJsonObject {
                            put(
                                "listenPort",
                                8080
                            )
                        })
                    }
                }.toString()
            )
        }
    }

    @Test
    fun `throws when file does not exist`() {
        val isolatedDirectory = Files.createTempDirectory("openai-stream-proxy-config-test-")
        try {
            assertFailsWith<Exception> {
                loadConfig(isolatedDirectory.resolve("missing.json").toString())
            }
        } finally {
            Files.delete(isolatedDirectory)
        }
    }

    @Test
    fun `throws on malformed json`() {
        assertFailsWith<Exception> {
            json.decodeFromString<ProxyConfig>(malformedJson)
        }
    }
}
