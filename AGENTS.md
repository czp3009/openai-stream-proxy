# AGENTS.md

Guidance for Codex when working in this repository.

## Build & Test

```bash
./gradlew :proxy:compileKotlinJvm            # compile proxy (JVM only, fast)
./gradlew :cli:compileKotlinJvm              # compile cli (JVM only, fast)
./gradlew :proxy:jvmTest                     # proxy tests (JVM only)
./gradlew :cli:jvmTest                       # cli tests (JVM only)
./gradlew build                              # build all modules (all platforms, slow)
./gradlew allTests                           # all tests (all platforms, slow)
```

Use JVM toolchain 21. See `gradle/libs.versions.toml` for Kotlin, Ktor, and other dependency versions.

This is a Kotlin Multiplatform repo. Several modules target JVM plus native platforms, so full `build` and
`allTests` are slow. Prefer the JVM-only commands above for ordinary compile/test validation unless the change is
specifically native-related.

Maintain the version in `projectVersion` in `gradle.properties`. Update the README examples whenever it changes.

Tests must be deterministic. For coroutine, socket, and server behavior, coordinate progress with primitives such as
`CompletableDeferred`, `Channel`, `Mutex`/`Semaphore`, test schedulers, or explicit client/server handshake signals.
Do not use sleeps, elapsed-time polling, probabilistic timing, or short timeout-based synchronization. `withTimeout`
is acceptable as a fail-fast deadlock guard, not as the mechanism that makes behavior happen.

## Releases

`build.yml` tests pushes to `master` and pull requests. It also builds the requested release artifacts for the
manual `release.yml` workflow. Choose `github`, `npm` or `all`. CI reads `printRootVersion`, uses the unprefixed
version as the GitHub tag and uploads the fat JAR and three native executables. Maven publication is separate.

Use the Kotlin/Native npm publishing plugin to build each host's tarball and test it offline with the launcher.
Publish the Linux-built launcher once, after all three platform versions are publicly available.
Configure the GitHub `npm` environment for `master`. On npm, authorize direct `npm publish` for
`czp3009/openai-stream-proxy`, workflow `release.yml` and environment `npm` on `@czp3009/openai-stream-proxy`
and its `-linux_x64`, `-macos_arm64` and `-mingw_x64` packages. Use OIDC only.
Use a fresh release version or prerelease without build metadata. Prereleases use the `next` tag.
Retry a partial npm release with the original artifacts. A different tarball requires a new version.

## Running Modules

For executable modules, prefer the developer's local IDEA run configuration so local arguments and environment
variables are used. Do not hard-code run configuration names here; ask the developer if the needed local config is
missing or misconfigured.

## Architecture

Kotlin Multiplatform project using Gradle version catalogs.

### Core Library: `proxy`

`proxy` is engine-agnostic. It uses common Ktor client/I/O APIs and expects consumers to provide the
`HttpClientEngine`.

`AbstractApiProxy` owns the shared proxy template:

- non-matching requests are passed through unchanged;
- matching conversion requests are rewritten, streamed from upstream SSE, accumulated, and returned as one
  non-streaming JSON response;
- hop-by-hop HTTP headers are stripped where appropriate;
- upstream failures are mapped to OpenAI-compatible errors where the public proxy contract requires it.

Conversion implementations:

- `ResponsesApiProxy`: non-streaming `POST /v1/responses` -> upstream `stream: true`, accumulated by
  `ResponseAccumulator`.
- `ChatCompletionsApiProxy`: non-streaming `POST /v1/chat/completions` -> upstream `stream: true` with
  `stream_options.include_usage=true`, accumulated by `ChatCompletionsAccumulator`.
- `PassthroughApiProxy`: unconditional forwarding; it never enters conversion flow.

Convert absent, null and false `stream` values. Pass through streaming requests and invalid flags.
Background Responses requests bypass conversion and header overrides. During aggregation, an SSE error
terminates the stream and supersedes all partial output.

`ResponseAccumulator` and `ChatCompletionsAccumulator` implement `SseAccumulator` and are not thread-safe;
call `accumulate()` from a single coroutine.

### CLI: `cli`

`cli` reads a JSON config file such as:

```json
{"timeoutSeconds": 600, "rules": [{"listenPort": 8080, "upstreamUrl": "https://api.openai.com"}]}
```

It starts one Ktor CIO server with one connector per rule. A single `HttpClientEngine` is shared by HTTP proxy
instances and the WebSocket upstream client, and is closed on application shutdown.

WebSocket requests are handled before the HTTP catch-all route. The CLI uses Ktor server `webSocket` and client
`webSocket`, maps `http(s)` upstream URLs to `ws(s)`, strips hop-by-hop, WebSocket handshake-generated, and
`Connection`-listed request headers before opening the upstream WebSocket, and pipes both sessions without payload
rewriting or whole-session buffering. Keep WebSocket passthrough as direct read-one-frame/write-one-frame logic with
zero-capacity Ktor frame channels for backpressure; do not aggregate WebSocket messages or sessions in memory.
Normal upstream WebSocket close reasons are forwarded downstream. If an upstream session ends without a normal
WebSocket close reason, the downstream session is closed with `1011 INTERNAL_ERROR`. If the upstream responds to the
WebSocket handshake with a non-101 status after the downstream has already been upgraded, the downstream receives a
WebSocket close frame rather than an HTTP error response.
`WebSocketProxy.kt` owns WebSocket header forwarding and bidirectional session piping.

Non-WebSocket HTTP requests go through the catch-all `route("/{...}")`, which selects:

- paths ending with `/responses` -> `ResponsesApiProxy`;
- paths ending with `/chat/completions` -> `ChatCompletionsApiProxy`;
- all other paths -> `PassthroughApiProxy`.

Proxy instances are cached by `(listen port, proxy class)` behind a coroutine-friendly `Mutex`.

Platform-specific CLI behavior:

- upstream client engine is CIO on JVM and Curl on native;
- logging and shutdown hooks use `expect/actual`;
- CLI targets JVM, mingwX64, linuxX64, and macosArm64 (not linuxArm64).

### Auxiliary Modules

- `sniffer`: JVM-only development reverse proxy that intentionally buffers and logs full HTTP bodies for traffic
  inspection. Do not copy its buffering style into production proxy paths.
- `mock-client-responses`: JVM-only OpenAI SDK test client for the Responses API.
- `mock-client-chat-completions`: JVM-only OpenAI SDK test client for Chat Completions.

## Testing Patterns

HTTP-level proxy and CLI tests use real Ktor CIO servers on ephemeral ports (`ServerSocket(0)`) with Ktor CIO clients
or raw sockets. WebSocket behavior should be tested through the full CLI server path, not only by unit-testing the
session piping helper.

SSE fixture files live under each module's `commonTest/resources` package path. Accumulator tests may feed parsed SSE
events directly.

When changing shared proxy behavior, prefer focused tests around the affected public behavior instead of broad
snapshot-style assertions.
