package com.hiczp.openai.stream.proxy.mockclient

import com.openai.client.okhttp.OpenAIOkHttpClient
import com.openai.models.responses.EasyInputMessage
import com.openai.models.responses.ResponseCreateParams
import com.openai.models.responses.ResponseInputItem
import io.github.oshai.kotlinlogging.KotlinLogging

private val logger = KotlinLogging.logger {}

fun main() {
    val apiKey = System.getenv("OPENAI_API_KEY")
        ?: error("OPENAI_API_KEY environment variable is required")

    val baseUrl = System.getenv("OPENAI_BASE_URL") ?: "http://localhost:8080/v1"
    val model = System.getenv("OPENAI_MODEL") ?: "gpt-5.3-codex"
    val prompt = System.getenv("OPENAI_PROMPT") ?: "Hello"
    val stream = System.getenv("OPENAI_STREAM")?.toBooleanStrictOrNull() ?: false

    logger.info { "Base URL: $baseUrl" }
    logger.info { "Model: $model" }
    logger.info { "Prompt: $prompt" }
    logger.info { "Stream: $stream" }

    val client = OpenAIOkHttpClient.builder()
        .apiKey(apiKey)
        .baseUrl(baseUrl)
        .build()

    val message = EasyInputMessage.builder()
        .role(EasyInputMessage.Role.USER)
        .content(prompt)
        .build()

    val params = ResponseCreateParams.builder()
        .inputOfResponse(listOf(ResponseInputItem.ofEasyInputMessage(message)))
        .model(model)
        .build()

    if (stream) {
        logger.info { "Sending streaming request..." }
        client.responses().createStreaming(params).use { streamResponse ->
            streamResponse.stream().forEach { event ->
                event.outputTextDelta().flatMap { it.delta() }.ifPresent { delta ->
                    print(delta)
                }
            }
        }
        println()
    } else {
        logger.info { "Sending non-streaming request..." }
        val response = client.responses().create(params)

        logger.info { "Response ID: ${response.id().orElse("unknown")}" }
        logger.info { "Status: ${response.status().orElse(null)}" }

        val text = response.output().orElse(emptyList())
            .mapNotNull { it.message().orElse(null) }
            .flatMap { it.content().orElse(emptyList()) }
            .mapNotNull { it.outputText().orElse(null) }
            .joinToString("") { it.text().orElse("") }

        println(text)
    }
}
