# openai-stream-proxy

A transparent proxy for OpenAI-compatible HTTP and WebSocket traffic. For supported HTTP JSON endpoints, it converts
non-streaming OpenAI API requests into upstream SSE streaming requests, aggregates the stream in memory, and sends a
non-streaming response to the downstream client.

Supports the **Responses API** (`/v1/responses`) and **Chat Completions API** (`/v1/chat/completions`).
The proxy passes streaming requests and background Responses requests through to the upstream.

WebSocket requests are proxied to the corresponding upstream `ws://` or `wss://` URL. Data is forwarded in both
directions as it arrives, with backpressure and without payload rewriting or whole-session buffering. For established
upstream WebSocket sessions, normal close reasons are forwarded and abnormal disconnects are reported to the downstream
client as WebSocket internal errors.

This project only converts between non-streaming and streaming modes. It does not support protocol conversion, including
but not limited to converting the Responses protocol to the Chat Completions protocol, or converting the Responses
protocol to the Anthropic protocol.

## Usage

Choose one of these ways to run the CLI:

- Run with `npx`: `npx @czp3009/openai-stream-proxy@latest`
- Download executables from the [releases page](https://github.com/czp3009/openai-stream-proxy/releases)
- [Build from source](#build)

Create `config.json` in the working directory:

```json
{
  "timeoutSeconds": 600,
  "rules": [
    {
      "listenPort": 8080,
      "upstreamUrl": "https://api.openai.com"
    },
    {
      "listenPort": 8081,
      "upstreamUrl": "https://some-other-provider.example.com"
    }
  ]
}
```

| Field                         | Description                                                          | Default |
|-------------------------------|----------------------------------------------------------------------|---------|
| `timeoutSeconds`              | Upstream request timeout in seconds                                  | `600`   |
| `rules`                       | List of proxy rules (port to upstream URL mappings)                  | —       |
| `rules[].forceSseContentType` | Treat HTTP 200 responses to supported `stream: true` requests as SSE | `false` |

Each rule maps a listen port to an upstream base URL. All paths under that port are proxied to the corresponding
upstream. With the config above:

- `POST http://localhost:8080/v1/responses` → `POST https://api.openai.com/v1/responses`
- `POST http://localhost:8080/v1/chat/completions` → `POST https://api.openai.com/v1/chat/completions`
- `POST http://localhost:8080/v1/other/path` → `POST https://api.openai.com/v1/other/path` (passthrough, not converted)
- `WS ws://localhost:8080/v1/realtime?model=...` → `WSS wss://api.openai.com/v1/realtime?model=...`
- `POST http://localhost:8081/v1/responses` → `POST https://some-other-provider.example.com/v1/responses`

For supported JSON POST requests with a `model` field, the proxy converts requests when `stream` is omitted,
`null`, `false` or `"false"`. Requests with `true` or `"true"` keep their streaming bodies. Other values pass
through unchanged for the upstream to validate.

Responses requests with `background: true` bypass conversion and header overrides, even when streaming is
requested. This lets you receive the initial response ID and poll for completion without waiting for generation.

During conversion, an upstream SSE error ends aggregation immediately. The proxy returns an OpenAI error
envelope with a corresponding HTTP error status, such as 429 for rate limits or 502 for an unrecognized error.
It discards partial output. Clients that requested streaming receive the original events.

By default, the proxy aggregates `text/event-stream` responses and relays ordinary JSON. If a converted request
receives HTTP 200 without a `Content-Type`, the proxy recognizes JSON objects and arrays by their opening
delimiter and treats other bodies as SSE.

Enable `forceSseContentType` on a rule when the upstream labels SSE with an incorrect media type such as
`application/json`.

```json
{
   "rules": [
      {
         "listenPort": 8080,
         "upstreamUrl": "https://chatgpt.com",
         "forceSseContentType": true
      }
   ]
}
```

The override applies to HTTP 200 responses for eligible requests sent upstream with streaming enabled.
It forces SSE parsing for converted requests and sets `Content-Type: text/event-stream` for clients already
using streaming. Enable it only for upstreams that reliably send SSE. Ordinary JSON then fails aggregation
with HTTP 502. Other HTTP statuses, including 204, keep the upstream status, content type and body.
Library users can pass `forceSseContentType = true` to `ResponsesApiProxy` or `ChatCompletionsApiProxy`.

For example, a non-streaming Chat Completions request from the downstream client:

```
POST /v1/chat/completions
Content-Type: application/json

{"model": "gpt-5.5", "messages": [{"role": "user", "content": "Hello"}]}
```

is rewritten to the following before being sent upstream:

```
POST /v1/chat/completions
Content-Type: application/json

{"model": "gpt-5.5", "messages": [{"role": "user", "content": "Hello"}], "stream": true, "stream_options": {"include_usage": true}}
```

The upstream SSE stream is then aggregated in memory and returned as a single non-streaming JSON response to the
downstream client.

For WebSocket requests, the proxy keeps the same path and query string, maps `http://` upstream URLs to `ws://` and
`https://` upstream URLs to `wss://`, and forwards request headers such as `Authorization`. WebSocket traffic is
forwarded bidirectionally in streaming mode with backpressure so the proxy can handle long-lived connections with low
memory usage. When the upstream closes the WebSocket normally, the close reason is forwarded downstream. If the upstream
WebSocket session ends without a normal close, the downstream WebSocket is closed with an internal error.

The request path is appended to `upstreamUrl`, so `upstreamUrl` typically should not include `/v1`.

Then run the CLI with the config file in place. For a downloaded or built JVM executable:

```bash
java -jar openai-stream-proxy-0.0.10-fat.jar
```

For a downloaded or built native executable on Linux:

```bash
./openai-stream-proxy-0.0.10-linuxX64.kexe
```

The proxy reads `config.json` from the working directory by default. To use a different path:

```bash
java -jar openai-stream-proxy-0.0.10-fat.jar --config-file /path/to/config.json
# or
java -jar openai-stream-proxy-0.0.10-fat.jar -c /path/to/config.json
# same with native executable
./openai-stream-proxy-0.0.10-linuxX64.kexe --config-file /path/to/config.json
# or with npx
npx @czp3009/openai-stream-proxy --config-file /path/to/config.json
```

## Build

```bash
# JVM
./gradlew :cli:shadowJar           # fat JAR

# Native executables (build on the corresponding platform)
./gradlew :cli:linkReleaseExecutableLinuxX64      # Linux x86_64
./gradlew :cli:linkReleaseExecutableMingwX64      # Windows x86_64
./gradlew :cli:linkReleaseExecutableMacosArm64    # macOS Apple Silicon
```

The fat JAR is output to `cli/build/libs/`. Native executables are output to
`cli/build/bin/<target>/releaseExecutable/`.

## Proxy Library

The `proxy` module is a Kotlin Multiplatform library you can embed in your own application. It is engine-agnostic — you
provide the Ktor `HttpClientEngine`, and the library handles request rewriting, SSE aggregation, and response assembly.
WebSocket passthrough is implemented by the CLI module, not by the `proxy` library classes.

### Gradle Dependency

```kotlin
dependencies {
   implementation("com.hiczp:openai-stream-proxy:0.0.10")
}
```

The library is published for JVM, mingwX64, linuxX64, linuxArm64, and macosArm64.

### Quick Start

```kotlin
import com.hiczp.openai.stream.proxy.ChatCompletionsApiProxy
import com.hiczp.openai.stream.proxy.PassthroughApiProxy
import com.hiczp.openai.stream.proxy.ResponsesApiProxy
import io.ktor.client.engine.cio.*
import io.ktor.http.*
import io.ktor.server.application.*
import io.ktor.server.cio.CIO as ServerCIO
import io.ktor.server.engine.*
import io.ktor.server.request.*
import io.ktor.server.response.*
import io.ktor.server.routing.*

fun main() {
    val engine = CIO.create()
    val upstreamUrl = "https://api.openai.com"
    val timeoutMillis = 600_000L

    val responsesProxy = ResponsesApiProxy(engine, upstreamUrl, timeoutMillis)
    val chatProxy = ChatCompletionsApiProxy(engine, upstreamUrl, timeoutMillis)
   val passthroughProxy = PassthroughApiProxy(engine, upstreamUrl, timeoutMillis)

    embeddedServer(ServerCIO, port = 8080) {
        routing {
            post("/v1/responses") {
               responsesProxy.proxy(
                    call.request.httpMethod,
                    call.request.uri,
                    call.request.headers,
                    call.receiveChannel(),
               ) { response ->
                  call.respond(response)
                }
            }
            post("/v1/chat/completions") {
               chatProxy.proxy(
                    call.request.httpMethod,
                    call.request.uri,
                    call.request.headers,
                    call.receiveChannel(),
               ) { response ->
                  call.respond(response)
                }
            }
           route("/{...}") {
              handle {
                 passthroughProxy.proxy(
                    call.request.httpMethod,
                    call.request.uri,
                    call.request.headers,
                    call.receiveChannel(),
                 ) { response ->
                    call.respond(response)
                 }
              }
            }
        }
    }.start(wait = true)
}
```

### How It Works

Conversion proxy classes follow the same flow:

1. **Validate** — Check the method, path, JSON content type and `model` field. Skip background Responses
   requests and convert only when `stream` is omitted, null or false (including `"false"`).
2. **Rewrite** — Add `stream: true` (and `stream_options` for Chat Completions) to the request body.
3. **Stream** — Send the rewritten request upstream as an SSE request.
4. **Aggregate** — Collect SSE events into a single accumulated response in memory.
5. **Respond** — Send a non-streaming JSON response to the downstream client through the injected responder.

Requests that don't match the conversion criteria are forwarded unchanged (passthrough). This also applies when a
protocol-specific proxy receives traffic outside its path match: for example, `ResponsesApiProxy` will passthrough
non-`*/responses` requests, and `ChatCompletionsApiProxy` will passthrough non-`*/chat/completions` requests.
`PassthroughApiProxy` skips conversion entirely and forwards every request unchanged.

### Proxy Classes

| Class                     | API              | Path match           |
|---------------------------|------------------|----------------------|
| `ResponsesApiProxy`       | Responses API    | `*/responses`        |
| `ChatCompletionsApiProxy` | Chat Completions | `*/chat/completions` |
| `PassthroughApiProxy`     | Any              | all requests         |

All proxy classes extend `AbstractApiProxy`, which provides streaming `passthrough()` for forwarding requests unchanged,
upstream error responses for failed or invalid upstream streams, and `stripHopByHopHeaders()` for header cleanup.

### Resource Lifecycle

The `HttpClientEngine` is **not** owned by the proxy — the caller is responsible for closing it when no longer needed
(e.g., on application shutdown). Do not call `close()` on the internal `HttpClient` created by the proxy, as this would
shut down the shared engine.

```kotlin
val engine = CIO.create()
try {
    val proxy = ResponsesApiProxy(engine, upstreamUrl)
    // ... use proxy
} finally {
    engine.close()
}
```

### Accumulators

SSE event aggregation is handled by `SseAccumulator` implementations:

| Accumulator                  | Used by                   | Terminal condition                                                |
|------------------------------|---------------------------|-------------------------------------------------------------------|
| `ResponseAccumulator`        | `ResponsesApiProxy`       | `response.completed`, `response.failed`, or `response.incomplete` |
| `ChatCompletionsAccumulator` | `ChatCompletionsApiProxy` | `data: [DONE]`                                                    |

Both accumulators also terminate on an `error` event, a payload with `type: "error"`, or an error envelope.
The resulting `response` contains the error and excludes previously accumulated output. A later completion
event cannot replace it. Call `accumulate()` from a single coroutine.

## Build Requirements

JVM toolchain: 21

## License

[MIT](LICENSE.txt)
