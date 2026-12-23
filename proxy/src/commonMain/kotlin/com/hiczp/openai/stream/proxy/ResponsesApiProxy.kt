package com.hiczp.openai.stream.proxy

import io.github.oshai.kotlinlogging.KotlinLogging
import io.ktor.client.engine.*
import io.ktor.http.*
import kotlinx.serialization.json.*

/**
 * Transparent proxy that converts downstream non-streaming OpenAI Responses API requests into
 * upstream SSE streaming requests, aggregates the SSE events in memory, and sends a downstream
 * response that behaves like the non-streaming Responses API.
 *
 * Background requests pass through unchanged so callers can retrieve or stream results themselves.
 * Completed and incomplete responses retain their response objects. A failed Response with an error
 * and a standalone SSE error both produce an OpenAI error envelope with a non-success HTTP status.
 * A failed Response without an error object retains its original response object.
 */
class ResponsesApiProxy(
    engine: HttpClientEngine,
    upstreamBaseUrl: String,
    timeoutMillis: Long = 600_000L,
    forceSseContentType: Boolean = false,
) : AbstractApiProxy(engine, upstreamBaseUrl, timeoutMillis, forceSseContentType) {
    override val logger = KotlinLogging.logger("com.hiczp.openai.stream.proxy.ResponsesApiProxy")

    override fun needConvert(method: HttpMethod, path: String): Boolean =
        method == HttpMethod.Post && path.endsWith("/responses")

    override fun shouldPassThrough(body: JsonObject): Boolean =
        (body["background"] as? JsonPrimitive)?.booleanOrNull == true

    override fun rewriteBody(bodyJson: JsonObject): JsonObject =
        JsonObject(bodyJson + ("stream" to JsonPrimitive(true)))

    override fun createAccumulator(): SseAccumulator = ResponseAccumulator()
}
