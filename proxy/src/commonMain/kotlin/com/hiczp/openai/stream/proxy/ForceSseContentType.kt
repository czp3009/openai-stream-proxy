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

@OptIn(InternalAPI::class)
internal fun HttpClient.installForceSseContentType() {
    val adapterPhase = PipelinePhase("ForceSseContentType")
    sendPipeline.insertPhaseBefore(HttpSendPipeline.Engine, adapterPhase)
    sendPipeline.intercept(adapterPhase) {
        if (context.attributes.contains(UpstreamStreamingRequest)) {
            val adapter = context.attributes.getOrNull(ResponseAdapterAttributeKey)
            if (adapter != null) {
                // Engines adapt the response into an SSE session before the receive pipeline runs.
                // Supply the corrected headers to that adapter as well as to the response below.
                context.attributes.put(
                    ResponseAdapterAttributeKey,
                    ResponseAdapter { request, status, headers, body, content, callContext ->
                        adapter.adapt(
                            request,
                            status,
                            headers.forStreamingResponse(status, request.attributes),
                            body,
                            content,
                            callContext,
                        )
                    },
                )
            }
        }
    }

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
