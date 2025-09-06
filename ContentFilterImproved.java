package com.modelfabric.service.server.config;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.modelfabric.service.service.ContentFilterService;
import org.reactivestreams.Publisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.Ordered;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.*;
import org.springframework.http.server.reactive.*;
import org.springframework.lang.NonNull;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * WebFilter that validates both request and response bodies
 * using an external AI Trust Validation service.
 * Improved version with better SSE stream handling and error management.
 */
@Component
public class ContentFilterImproved implements WebFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(ContentFilterImproved.class);

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final WebClient validationServiceClient;
    private final boolean enabled;
    private final String validationServiceBasePath;
    private final ContentFilterService contentFilterService;

    public ContentFilterImproved(WebClient.Builder webClientBuilder,
                                @Value("${ai-trust-service.host:ai-trust-service.ai-trust-service.svc.cluster.local}") String host,
                                @Value("${ai-trust-service.port:8000}") int port,
                                @Value("${ai-trust-service.protocol:http}") String protocol,
                                @Value("${ai-trust-service.base-path:/api/v1}") String basePath,
                                @Value("${ai-trust-service.enabled:false}") boolean enabled,
                                ContentFilterService contentFilterService) {
        this.enabled = enabled;
        this.validationServiceBasePath = basePath;
        this.validationServiceClient = webClientBuilder
            .baseUrl(protocol + "://" + host + ":" + port)
            .build();
        this.contentFilterService = contentFilterService;

        log.info("ContentFilterImproved initialized with base URL: {}://{}:{}{}, enabled={}",
            protocol, host, port, basePath, enabled);
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE;
    }

    @Override
    public @NonNull Mono<Void> filter(@NonNull ServerWebExchange exchange, @NonNull WebFilterChain chain) {
        if (!enabled) {
            return chain.filter(exchange);
        }

        String path = exchange.getRequest().getPath().value();
        String tenant = exchange.getRequest().getHeaders().getFirst("X-MF-TENANT");

        // === Request validation ===
        if (path.startsWith("/v1/chat/completions") && tenant != null) {
            return DataBufferUtils.join(exchange.getRequest().getBody())
                .flatMap(buffer -> {
                    byte[] bodyBytes = new byte[buffer.readableByteCount()];
                    buffer.read(bodyBytes);
                    DataBufferUtils.release(buffer);
                    String requestBody = new String(bodyBytes, StandardCharsets.UTF_8);

                    log.debug("Captured request body ({} chars)", requestBody.length());

                    return validateContent(requestBody, exchange, tenant, true)
                        .flatMap(unsafeJson -> {
                            if (!unsafeJson.isEmpty()) {
                                log.warn("Blocking unsafe request — returning validation service JSON");
                                return writeJsonResponse(exchange.getResponse(), unsafeJson);
                            }

                            // re-inject body for downstream
                            ServerHttpRequest mutatedRequest = new ServerHttpRequestDecorator(exchange.getRequest()) {
                                @Override
                                public Flux<DataBuffer> getBody() {
                                    DataBufferFactory factory = exchange.getResponse().bufferFactory();
                                    return Flux.just(factory.wrap(bodyBytes));
                                }
                            };

                            ServerHttpResponseDecorator decoratedResponse = new ServerHttpResponseDecorator(exchange.getResponse()) {
                                @Override
                                public @NonNull Mono<Void> writeWith(@NonNull Publisher<? extends DataBuffer> body) {
                                    MediaType contentType = getDelegate().getHeaders().getContentType();
                                    if (contentType != null && MediaType.APPLICATION_JSON.isCompatibleWith(contentType)) {
                                        log.debug("Intercepting full JSON response (non-streaming)");
                                        return super.writeWith(validateJsonResponse(body, exchange, tenant));
                                    }
                                    return super.writeWith(body);
                                }

                                @Override
                                public @NonNull Mono<Void> writeAndFlushWith(@NonNull Publisher<? extends Publisher<? extends DataBuffer>> body) {
                                    MediaType contentType = getDelegate().getHeaders().getContentType();
                                    if (contentType != null && MediaType.TEXT_EVENT_STREAM.isCompatibleWith(contentType)) {
                                        log.debug("Intercepting SSE response (streaming)");
                                        Flux<Publisher<? extends DataBuffer>> intercepted = Flux.from(body)
                                            .map(p -> validateSseStream(p, exchange, tenant));
                                        return super.writeAndFlushWith(intercepted);
                                    }
                                    return super.writeAndFlushWith(body);
                                }
                            };

                            return chain.filter(exchange.mutate()
                                    .request(mutatedRequest)
                                    .response(decoratedResponse)
                                    .build());
                        });
                });
        }

        return chain.filter(exchange);
    }

    // === JSON (non-streaming) ===
    private Flux<DataBuffer> validateJsonResponse(Publisher<? extends DataBuffer> body,
                                                  ServerWebExchange exchange,
                                                  String tenant) {
        DataBufferFactory bufferFactory = exchange.getResponse().bufferFactory();

        return DataBufferUtils.join(body)
            .flatMapMany(buffer -> {
                byte[] bodyBytes = new byte[buffer.readableByteCount()];
                buffer.read(bodyBytes);
                DataBufferUtils.release(buffer);

                String fullBody = new String(bodyBytes, StandardCharsets.UTF_8);
                log.debug("Captured full JSON response ({} chars)", fullBody.length());

                return validateContent(fullBody, exchange, tenant, false)
                    .flatMapMany(result -> {
                        if (!result.isEmpty()) {
                            log.warn("Blocking JSON response — returning validation service JSON");
                            return Flux.just(bufferFactory.wrap(result.getBytes(StandardCharsets.UTF_8)));
                        }
                        return Flux.just(bufferFactory.wrap(bodyBytes));
                    })
                    .onErrorResume(ex -> {
                        log.error("Validation failed for JSON response: {}", ex.getMessage());
                        return Flux.just(bufferFactory.wrap(bodyBytes));
                    });
            });
    }

    // === Improved SSE streaming ===
    private Flux<DataBuffer> validateSseStream(Publisher<? extends DataBuffer> body,
                                               ServerWebExchange exchange,
                                               String tenant) {
        DataBufferFactory bufferFactory = exchange.getResponse().bufferFactory();
        AtomicBoolean shouldStop = new AtomicBoolean(false);
        Sinks.One<Void> completionSignal = Sinks.one();

        return Flux.from(body)
            .takeUntil(item -> shouldStop.get()) // Use AtomicBoolean for immediate stopping
            .flatMapSequential(db -> {
                if (shouldStop.get()) {
                    DataBufferUtils.release(db);
                    return Mono.empty();
                }

                byte[] bodyBytes = new byte[db.readableByteCount()];
                db.read(bodyBytes);
                DataBufferUtils.release(db);

                String chunk = new String(bodyBytes, StandardCharsets.UTF_8);
                log.debug("Intercepted SSE chunk ({} chars)", chunk.length());

                return validateContent(chunk, exchange, tenant, false)
                    .flatMap(filtered -> {
                        if (!filtered.isEmpty()) {
                            log.warn("Unsafe SSE chunk detected — sending final content_filter event");
                            shouldStop.set(true);
                            completionSignal.tryEmitEmpty();

                            String finalEvent = buildContentFilterEvent(filtered);
                            return Mono.just(bufferFactory.wrap(finalEvent.getBytes(StandardCharsets.UTF_8)));
                        }
                        return Mono.just(bufferFactory.wrap(bodyBytes));
                    })
                    .onErrorResume(ex -> {
                        log.error("Validation error while processing SSE chunk: {}", ex.getMessage());
                        // Continue with original chunk on validation error
                        return Mono.just(bufferFactory.wrap(bodyBytes));
                    });
            })
            .doOnComplete(() -> {
                if (!shouldStop.get()) {
                    completionSignal.tryEmitEmpty();
                }
            })
            .doOnError(ex -> {
                log.error("Error in SSE stream processing: {}", ex.getMessage());
                completionSignal.tryEmitError(ex);
            })
            .doFinally(signalType -> {
                log.debug("SSE stream processing completed with signal: {}", signalType);
            });
    }

    // === Build content filter event ===
    private String buildContentFilterEvent(String filteredJson) {
        return "data: {\"choices\":[{\"content_filter_results\":" +
            filteredJson +
            ",\"delta\":{},\"finish_reason\":\"content_filter\"}]}\n\n";
    }

    // === Call validation service with improved error handling ===
    private Mono<String> validateContent(String content, ServerWebExchange exchange, String tenant, boolean isRequest) {
        String validationUri = this.validationServiceBasePath + "/" + tenant + "/analyze";

        String payload;
        try {
            var requestJson = objectMapper.createObjectNode();
            requestJson.put("text", content);
            requestJson.put("source", isRequest ? "request" : "response");
            payload = objectMapper.writeValueAsString(requestJson);
            log.debug("Validation payload created ({} chars, isRequest={})", payload.length(), isRequest);
        } catch (JsonProcessingException e) {
            log.warn("Failed to create validation payload: {}", e.getMessage());
            return Mono.just("");
        }

        return this.validationServiceClient.post()
            .uri(validationUri)
            .contentType(MediaType.APPLICATION_JSON)
            .headers(h -> h.addAll(exchange.getRequest().getHeaders()))
            .bodyValue(payload)
            .retrieve()
            .bodyToMono(String.class)
            .doOnNext(resp -> log.debug("Received validation response ({} chars, isRequest={})", resp.length(), isRequest))
            .map(contentFilterService::extractIfUnsafe)
            .defaultIfEmpty("")
            .onErrorResume(ex -> {
                log.error("Validation service error (isRequest={}): {}", isRequest, ex.getMessage());
                return Mono.just(""); // Continue processing on validation service errors
            })
            .subscribeOn(Schedulers.boundedElastic()); // Use bounded elastic scheduler for I/O
    }

    // === Utility ===
    private Mono<Void> writeJsonResponse(ServerHttpResponse response, String json) {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        DataBuffer buffer = response.bufferFactory().wrap(bytes);
        response.getHeaders().setContentType(MediaType.APPLICATION_JSON);
        response.setStatusCode(HttpStatus.OK);
        return response.writeWith(Mono.just(buffer));
    }
}