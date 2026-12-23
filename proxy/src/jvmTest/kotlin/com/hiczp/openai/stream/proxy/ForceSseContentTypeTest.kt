package com.hiczp.openai.stream.proxy

import io.ktor.client.*
import io.ktor.client.engine.*
import io.ktor.client.engine.cio.*
import io.ktor.client.request.*
import io.ktor.client.statement.*
import io.ktor.http.*
import io.ktor.http.content.*
import io.ktor.server.engine.*
import io.ktor.server.request.*
import io.ktor.server.response.*
import io.ktor.server.routing.*
import io.ktor.utils.io.*
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.*
import java.net.ServerSocket
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import io.ktor.server.cio.CIO as ServerCIO

class ForceSseContentTypeTest {
    private data class ApiCase(
        val path: String,
        val fixture: String,
        val responseObject: String,
        val createProxy: (HttpClientEngine, String, Boolean) -> AbstractApiProxy,
    )

    private data class CapturedRequest(val body: String, val headers: Headers)

    private val cases = listOf(
        ApiCase("/v1/responses", "responses_sse.txt", "response") { engine, upstream, force ->
            ResponsesApiProxy(engine, upstream, forceSseContentType = force)
        },
        ApiCase("/v1/chat/completions", "chat_completions_sse.txt", "chat.completion") { engine, upstream, force ->
            ChatCompletionsApiProxy(engine, upstream, forceSseContentType = force)
        },
    )

    private fun fixture(name: String): ByteArray =
        javaClass.getResourceAsStream("/com/hiczp/openai/stream/proxy/$name")!!.readAllBytes()

    private fun request(stream: Boolean? = null): String = buildJsonObject {
        put("model", "test-model")
        put("input", "hello")
        putJsonArray("messages") {
            add(buildJsonObject { put("role", "user"); put("content", "hello") })
        }
        if (stream != null) put("stream", stream)
    }.toString()

    private fun freePort(): Int = ServerSocket(0).use { it.localPort }

    private suspend fun withProxy(
        case: ApiCase,
        force: Boolean,
        body: ByteArray = fixture(case.fixture),
        responseType: ContentType? = null,
        status: HttpStatusCode = HttpStatusCode.OK,
        upstreamRequestReceived: CompletableDeferred<Unit>? = null,
        block: suspend (HttpClient, String, CompletableDeferred<CapturedRequest>) -> Unit,
    ) {
        val upstreamPort = freePort()
        val downstreamPort = freePort()
        val captured = CompletableDeferred<CapturedRequest>()
        val upstream = embeddedServer(ServerCIO, port = upstreamPort) {
            routing {
                post(case.path) {
                    upstreamRequestReceived?.complete(Unit)
                    val requestHeaders = Headers.build { appendAll(call.request.headers) }
                    captured.complete(CapturedRequest(call.receiveText(), requestHeaders))
                    call.respond(object : OutgoingContent.ByteArrayContent() {
                        override val status = status
                        override val contentType = responseType
                        override val headers = headersOf("X-Upstream-Test", "preserved")
                        override fun bytes() = body
                    })
                }
            }
        }.start()
        val engine = CIO.create()
        val proxy = case.createProxy(engine, "http://127.0.0.1:$upstreamPort", force)
        val downstream = embeddedServer(ServerCIO, port = downstreamPort) {
            routing {
                post(case.path) {
                    proxy.proxy(
                        call.request.httpMethod,
                        call.request.uri,
                        call.request.headers,
                        call.receiveChannel()
                    ) {
                        call.respond(it)
                    }
                }
            }
        }.start()
        try {
            HttpClient(CIO).use { client ->
                block(client, "http://127.0.0.1:$downstreamPort${case.path}", captured)
            }
        } finally {
            downstream.stop()
            upstream.stop()
            engine.close()
        }
    }

    @Test
    fun `aggregates both APIs when SSE content type is missing or incorrect`() = runTest {
        for (case in cases) {
            for (type in listOf(null, ContentType.Application.Json)) {
                withProxy(case, force = true, responseType = type) { client, url, captured ->
                    val response = client.post(url) {
                        contentType(ContentType.Application.Json)
                        header(HttpHeaders.Authorization, "Bearer test-token")
                        header(HttpHeaders.UserAgent, "test-client")
                        setBody(request(stream = false))
                    }
                    assertEquals(HttpStatusCode.OK, response.status)
                    assertEquals(ContentType.Application.Json, response.contentType()?.withoutParameters())
                    val result = Json.parseToJsonElement(response.bodyAsText()).jsonObject
                    assertEquals(case.responseObject, result.getValue("object").jsonPrimitive.content)
                    assertEquals("preserved", response.headers["X-Upstream-Test"])
                    val sent = captured.await()
                    assertEquals(JsonPrimitive(true), Json.parseToJsonElement(sent.body).jsonObject["stream"])
                    assertEquals("Bearer test-token", sent.headers[HttpHeaders.Authorization])
                    assertEquals("test-client", sent.headers[HttpHeaders.UserAgent])
                }
            }
        }
    }

    @Test
    fun `null stream converts and missing content type permits SSE by default`() = runTest {
        for (case in cases) {
            withProxy(case, force = false) { client, url, captured ->
                val response = client.post(url) {
                    contentType(ContentType.Application.Json)
                    setBody("""{"model":"test-model","stream":null}""")
                }
                assertEquals(HttpStatusCode.OK, response.status)
                assertEquals(ContentType.Application.Json, response.contentType()?.withoutParameters())
                val result = Json.parseToJsonElement(response.bodyAsText()).jsonObject
                assertEquals(case.responseObject, result.getValue("object").jsonPrimitive.content)
                val sent = Json.parseToJsonElement(captured.await().body).jsonObject
                assertEquals(JsonPrimitive(true), sent["stream"])
                if (case.path.endsWith("/chat/completions")) {
                    assertEquals(JsonPrimitive(true), sent.getValue("stream_options").jsonObject["include_usage"])
                }
            }
        }
    }

    @Test
    fun `missing content type still allows an ordinary JSON response`() = runTest {
        val json = " \n  " + """{"object":"response","output":[]}"""
        withProxy(cases.first(), force = false, body = json.encodeToByteArray()) { client, url, _ ->
            val response = client.post(url) {
                contentType(ContentType.Application.Json)
                setBody(request())
            }
            assertEquals(HttpStatusCode.OK, response.status)
            assertEquals(ContentType.Application.Json, response.contentType()?.withoutParameters())
            assertEquals("preserved", response.headers["X-Upstream-Test"])
            assertEquals(json, response.bodyAsText())
        }
    }

    @Test
    fun `background Responses pass through without aggregation or header changes`() = runTest {
        val queued = """{"id":"resp_1","status":"queued"}"""
        for (stream in listOf(null, false, true)) {
            val original = buildJsonObject {
                put("model", "test-model")
                put("background", true)
                if (stream != null) put("stream", stream)
            }.toString()
            withProxy(
                cases.first(), force = true, body = queued.encodeToByteArray(), responseType = ContentType.Application.Json,
            ) { client, url, captured ->
                val response = client.post(url) {
                    contentType(ContentType.Application.Json)
                    setBody(original)
                }
                assertEquals(HttpStatusCode.OK, response.status)
                assertEquals(ContentType.Application.Json, response.contentType()?.withoutParameters())
                assertEquals(queued, response.bodyAsText())
                assertEquals(original, captured.await().body)
            }
        }
    }

    @Test
    fun `an in-stream error takes precedence over partial output and later completion`() = runTest {
        val chat = """
            data: {"id":"test","choices":[{"index":0,"delta":{"content":"partial"}}]}

            data: {"error":{"message":"slow down","code":"rate_limit_exceeded"}}

            data: [DONE]


        """.trimIndent()
        val responses = """
            event: response.output_item.done
            data: {"output_index":0,"item":{"type":"message","text":"partial"}}

            event: error
            data: {"type":"error","message":"slow down","code":"rate_limit_exceeded"}

            event: response.completed
            data: {"response":{"id":"test","object":"response"}}


        """.trimIndent()
        for (case in cases) {
            val body = if (case.path.endsWith("/responses")) responses else chat
            withProxy(
                case, force = false, body = body.encodeToByteArray(), responseType = ContentType.Text.EventStream,
            ) { client, url, _ ->
                val response = client.post(url) {
                    contentType(ContentType.Application.Json)
                    setBody(request())
                }
                assertEquals(HttpStatusCode.TooManyRequests, response.status)
                assertEquals("preserved", response.headers["X-Upstream-Test"])
                val result = Json.parseToJsonElement(response.bodyAsText()).jsonObject
                assertEquals(setOf("error"), result.keys)
                val error = result.getValue("error").jsonObject
                assertEquals("slow down", error.getValue("message").jsonPrimitive.content)
                assertEquals("rate_limit_exceeded", error.getValue("code").jsonPrimitive.content)
                assertEquals("rate_limit_error", error.getValue("type").jsonPrimitive.content)
            }
        }
    }

    @Test
    fun `uncoded errors in data terminate conversion but leave explicit streaming alone`() = runTest {
        val body = """data: {"type":"error","message":"generation failed"}""" + "\n\n"
        for (case in cases) {
            withProxy(
                case, force = false, body = body.encodeToByteArray(), responseType = ContentType.Text.EventStream,
            ) { client, url, _ ->
                val converted = client.post(url) {
                    contentType(ContentType.Application.Json)
                    setBody(request())
                }
                assertEquals(HttpStatusCode.BadGateway, converted.status)
                val error = Json.parseToJsonElement(converted.bodyAsText()).jsonObject.getValue("error").jsonObject
                assertEquals("generation failed", error.getValue("message").jsonPrimitive.content)
                assertEquals("upstream_error", error.getValue("type").jsonPrimitive.content)

                val streaming = client.post(url) {
                    contentType(ContentType.Application.Json)
                    setBody(request(stream = true))
                }
                assertEquals(HttpStatusCode.OK, streaming.status)
                assertEquals(body, streaming.bodyAsText())
            }
        }
    }

    @Test
    fun `already streaming requests gain the header without aggregation or body rewriting`() = runTest {
        for (case in cases) {
            for (stream in listOf(JsonPrimitive(true), JsonPrimitive("true"))) {
                val original = JsonObject(
                    Json.parseToJsonElement(request()).jsonObject + ("stream" to stream),
                ).toString()
                withProxy(case, force = true) { client, url, captured ->
                    val response = client.post(url) {
                        contentType(ContentType.Application.Json)
                        setBody(original)
                    }
                    assertEquals(ContentType.Text.EventStream, response.contentType()?.withoutParameters())
                    assertEquals(fixture(case.fixture).decodeToString(), response.bodyAsText())
                    assertEquals(original, captured.await().body)
                }
            }
        }
    }

    @Test
    fun `a stream flag at the end of a large chunked request prevents conversion`() = runTest {
        val original = buildJsonObject {
            put("model", "test-model")
            put("input", "abc".repeat(50_000))
            put("stream", true)
        }.toString()
        withProxy(cases.first(), force = false) { client, url, captured ->
            val response = client.post(url) {
                setBody(object : OutgoingContent.WriteChannelContent() {
                    override val contentType = ContentType.Application.Json
                    override suspend fun writeTo(channel: ByteWriteChannel) {
                        for (chunk in original.chunked(8192)) {
                            channel.writeStringUtf8(chunk)
                            channel.flush()
                        }
                    }
                })
            }
            assertEquals(HttpStatusCode.OK, response.status)
            assertNull(response.contentType())
            assertEquals(fixture(cases.first().fixture).decodeToString(), response.bodyAsText())
            assertEquals(original, captured.await().body)
        }
    }

    @Test
    fun `no content responses are forwarded without starting an SSE session`() = runTest {
        for (force in listOf(false, true)) {
            withProxy(
                cases.first(), force, body = byteArrayOf(), status = HttpStatusCode.NoContent,
            ) { client, url, _ ->
                val response = client.post(url) {
                    contentType(ContentType.Application.Json)
                    setBody(request())
                }
                assertEquals(HttpStatusCode.NoContent, response.status)
                assertNull(response.contentType())
                assertEquals("preserved", response.headers["X-Upstream-Test"])
                assertEquals("", response.bodyAsText())
            }
        }
    }

    @Test
    fun `invalid stream values pass through unchanged without forcing SSE`() = runTest {
        val error = """{"error":{"message":"invalid stream"}}"""
        val invalidValues = listOf(
            JsonPrimitive(1), JsonPrimitive("invalid"), JsonObject(emptyMap()), JsonArray(emptyList()),
        )
        for (value in invalidValues) {
            val body = buildJsonObject {
                put("model", "test-model")
                put("stream", value)
            }.toString()
            withProxy(
                cases.first(), force = true, body = error.encodeToByteArray(), responseType = ContentType.Application.Json,
            ) { client, url, captured ->
                val response = client.post(url) {
                    contentType(ContentType.Application.Json)
                    setBody(body)
                }
                assertEquals(HttpStatusCode.OK, response.status, body)
                assertEquals(ContentType.Application.Json, response.contentType()?.withoutParameters())
                assertEquals(error, response.bodyAsText())
                assertEquals(body, captured.await().body)
            }
        }
    }

    @Test
    fun `non-200 responses retain their status JSON content type and error body`() = runTest {
        val errorBody = """{"error":{"message":"upstream failure","code":"test_error"}}""".encodeToByteArray()
        val statuses = listOf(
            HttpStatusCode.BadRequest,
            HttpStatusCode.Unauthorized,
            HttpStatusCode.TooManyRequests,
            HttpStatusCode.InternalServerError,
            HttpStatusCode.Created,
        )
        for (status in statuses) {
            withProxy(
                cases.first(), force = true, body = errorBody,
                responseType = ContentType.Application.Json, status = status,
            ) { client, url, _ ->
                val response = client.post(url) {
                    contentType(ContentType.Application.Json)
                    setBody(request())
                }
                assertEquals(status, response.status)
                assertEquals(ContentType.Application.Json, response.contentType()?.withoutParameters())
                assertEquals(errorBody.decodeToString(), response.bodyAsText())
                assertEquals("preserved", response.headers["X-Upstream-Test"])
            }
        }
    }

    @Test
    fun `200 JSON mistaken for SSE fails with an upstream error instead of succeeding`() = runTest {
        withProxy(
            cases.first(), force = true, body = """{"error":{"message":"failure"}}""".encodeToByteArray(),
            responseType = ContentType.Application.Json,
        ) { client, url, _ ->
            val response = client.post(url) {
                contentType(ContentType.Application.Json)
                setBody(request())
            }
            assertEquals(HttpStatusCode.BadGateway, response.status)
            val body = Json.parseToJsonElement(response.bodyAsText()).jsonObject
            assertEquals("upstream_error", body.getValue("error").jsonObject.getValue("type").jsonPrimitive.content)
        }
    }

    @Test
    fun `unsupported paths stream requests through without forcing SSE content type`() = runTest {
        val responseBody = """{"data":[]}""".encodeToByteArray()
        for (api in cases) {
            val case = api.copy(path = "/v1/images/generations")
            val upstreamReceived = CompletableDeferred<Unit>()
            withProxy(
                case, force = true, body = responseBody, responseType = ContentType.Application.Json,
                upstreamRequestReceived = upstreamReceived,
            ) { client, url, captured ->
                val prefix = """{"stream":true,"model":"test-model","prompt":""""
                val suffix = """a cat"}"""
                val response = client.post(url) {
                    setBody(object : OutgoingContent.WriteChannelContent() {
                        override val contentType = ContentType.Application.Json
                        override suspend fun writeTo(channel: ByteWriteChannel) {
                            channel.writeStringUtf8(prefix)
                            channel.flush()
                            // The upstream must receive the request before the upload finishes.
                            upstreamReceived.await()
                            channel.writeStringUtf8(suffix)
                        }
                    })
                }
                assertEquals(ContentType.Application.Json, response.contentType()?.withoutParameters())
                assertEquals(responseBody.decodeToString(), response.bodyAsText())
                assertEquals(prefix + suffix, captured.await().body)
            }
        }
    }

    @Test
    fun `invalid API requests do not force SSE content type`() = runTest {
        val body = """{"stream":true}"""
        for (case in cases) {
            withProxy(case, force = true, responseType = ContentType.Application.Json) { client, url, captured ->
                val response = client.post(url) {
                    contentType(ContentType.Application.Json)
                    setBody(body)
                }
                assertEquals(ContentType.Application.Json, response.contentType()?.withoutParameters())
                assertEquals(fixture(case.fixture).decodeToString(), response.bodyAsText())
                assertEquals(body, captured.await().body)
            }
        }
    }
}
