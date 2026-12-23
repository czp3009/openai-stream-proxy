package com.hiczp.openai.stream.proxy

import io.ktor.http.*
import io.ktor.http.content.*
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.contentOrNull

object OpenAiErrors {
    /** Map errors delivered inside a successful HTTP stream to a non-streaming API error. */
    internal fun fromStream(error: JsonObject): ByteArrayContent {
        fun field(key: String) = (error[key] as? JsonPrimitive)?.contentOrNull

        val code = field("code")
        val type = field("type")?.takeUnless { it == "error" }
        val (status, defaultType) = when (code ?: type) {
            "insufficient_quota", "rate_limit_exceeded", "usage_not_included", "rate_limit_error" ->
                HttpStatusCode.TooManyRequests to "rate_limit_error"
            "server_is_overloaded", "slow_down" -> HttpStatusCode.ServiceUnavailable to "server_error"
            "server_error" -> HttpStatusCode.InternalServerError to "server_error"
            "vector_store_timeout" -> HttpStatusCode.GatewayTimeout to "server_error"
            "invalid_request_error", "invalid_prompt", "invalid_image", "invalid_image_format",
            "invalid_base64_image", "invalid_image_url", "image_too_large", "image_too_small",
            "image_parse_error", "image_content_policy_violation", "invalid_image_mode", "image_file_too_large",
            "unsupported_image_media_type", "empty_image_file", "failed_to_download_image", "image_file_not_found" ->
                HttpStatusCode.BadRequest to "invalid_request_error"
            else -> HttpStatusCode.BadGateway to "upstream_error"
        }
        return errorResponse(
            message = field("message") ?: "Upstream response failed",
            type = type ?: defaultType,
            param = field("param").orEmpty(),
            code = code ?: type ?: defaultType,
            status = status,
        )
    }

    /**
     * Builds the JSON body bytes for an OpenAI-compatible error envelope.
     *
     * @param message the human-readable error message (placed in `error.message`).
     * @param type the error type (placed in `error.type`).
     * @param param the error param (placed in `error.param`). Defaults to `""`.
     * @param code the error code (placed in `error.code`). Defaults to [type].
     * @return a JSON byte array with an OpenAI error envelope.
     */
    fun errorResponseBody(
        message: String,
        type: String,
        param: String = "",
        code: String = type,
    ): ByteArray {
        val body = JsonObject(
            mapOf(
                "error" to JsonObject(
                    mapOf(
                        "message" to JsonPrimitive(message),
                        "type" to JsonPrimitive(type),
                        "param" to JsonPrimitive(param),
                        "code" to JsonPrimitive(code),
                    )
                )
            )
        )
        return body.toString().encodeToByteArray()
    }

    /**
     * Builds an OpenAI-compatible error response.
     *
     * @param message the human-readable error message (placed in `error.message`).
     * @param type the error type (placed in `error.type`).
     * @param param the error param (placed in `error.param`). Defaults to `""`.
     * @param code the error code (placed in `error.code`). Defaults to [type].
     * @param status the HTTP status code for the response. Defaults to `502 Bad Gateway`.
     * @return a [ByteArrayContent] with content type `application/json`
     *   and an error object following the OpenAI error envelope format.
     */
    fun errorResponse(
        message: String,
        type: String,
        param: String = "",
        code: String = type,
        status: HttpStatusCode = HttpStatusCode.BadGateway,
    ): ByteArrayContent {
        return ByteArrayContent(
            bytes = errorResponseBody(
                message = message,
                type = type,
                param = param,
                code = code,
            ),
            contentType = ContentType.Application.Json,
            status = status,
        )
    }
}
