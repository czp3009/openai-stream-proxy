package com.hiczp.openai.stream.proxy

import io.ktor.client.*
import io.ktor.client.call.*
import io.ktor.client.request.*
import io.ktor.client.statement.*
import io.ktor.http.*
import io.ktor.util.*
import io.ktor.util.pipeline.*
import io.ktor.utils.io.*

internal val UpstreamStreamingRequest = AttributeKey<Unit>("UpstreamStreamingRequest")
private val UntypedBody = AttributeKey<ByteReadChannel>("UntypedBody")

/** Inspect the channel before Ktor's lazy SSE reader starts, without consuming either response format. */
@OptIn(InternalAPI::class)
internal suspend fun HttpResponse.untypedJsonBody(): ByteReadChannel? {
    val body = request.attributes.getOrNull(UntypedBody) ?: return null
    var offset = 0
    // Bound lookahead so a whitespace-only stream cannot fill the channel before collection starts.
    while (offset < 8192 && body.awaitContent(offset + 1)) {
        val source = body.readBuffer.peek()
        source.skip(offset.toLong())
        while (!source.exhausted()) {
            when (source.readByte().toInt().toChar()) {
                ' ', '\t', '\r', '\n' -> offset++
                '{', '[' -> return body
                else -> return null
            }
        }
    }
    return null
}

@OptIn(InternalAPI::class)
internal fun HttpClient.installSseContentTypeHandling(force: Boolean) {
    val adapterPhase = PipelinePhase("SseContentType")
    sendPipeline.insertPhaseBefore(HttpSendPipeline.Engine, adapterPhase)
    sendPipeline.intercept(adapterPhase) {
        if (!context.attributes.contains(UpstreamStreamingRequest)) return@intercept
        val adapter = context.attributes.getOrNull(ResponseAdapterAttributeKey) ?: return@intercept
        // Engines adapt the response into an SSE session before the receive pipeline runs.
        context.attributes.put(
            ResponseAdapterAttributeKey,
            ResponseAdapter { request, status, headers, body, content, callContext ->
                // Ktor also treats 204 as SSE. Only 200 responses should enter aggregation.
                if (status != HttpStatusCode.OK) return@ResponseAdapter null
                if (!force && headers[HttpHeaders.ContentType] == null) {
                    request.attributes.put(UntypedBody, body)
                }
                adapter.adapt(
                    request,
                    status,
                    if (force) headers.forStreamingResponse(status, request.attributes) else headers,
                    body,
                    content,
                    callContext,
                )
            },
        )
    }

    if (!force) return

    receivePipeline.intercept(HttpReceivePipeline.Before) {
        val response = subject
        val headers = response.headers.forStreamingResponse(response.status, response.request.attributes)
        if (headers !== response.headers) {
            // Keep the original body channel and call lifecycle; only replace the headers.
            proceedWith(response.call.replaceResponse(headers) { rawContent }.response)
        }
    }
}

private fun Headers.forStreamingResponse(status: HttpStatusCode, attributes: Attributes): Headers {
    if (status != HttpStatusCode.OK || !attributes.contains(UpstreamStreamingRequest) ||
        this[HttpHeaders.ContentType] == ContentType.Text.EventStream.toString()
    ) {
        return this
    }
    return Headers.build {
        appendAll(this@forStreamingResponse)
        set(HttpHeaders.ContentType, ContentType.Text.EventStream.toString())
    }
}
