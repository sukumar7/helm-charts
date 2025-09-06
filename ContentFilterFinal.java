package com.modelfabric.service.server.config;

import org.reactivestreams.Publisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.*;
import org.springframework.http.server.reactive.*;
import org.springframework.lang.NonNull;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Final optimized WebFilter for content validation with improved SSE stream handling
 */
@Component
public class ContentFilterFinal implements WebFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(ContentFilterFinal.class);

    private final StreamValidationService validationService;
    private final StreamValidationConfig config;

    public ContentFilterFinal(StreamValidationService validationService,
                             StreamValidationConfig config) {
        this.validationService = validationService;
        this.config = config;
        
        log.info("ContentFilterFinal initialized, enabled={}", config.isEnabled());
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE;
    }

    @Override
    public @NonNull Mono<Void> filter(@NonNull ServerWebExchange exchange, @NonNull WebFilterChain chain) {
        if (!config.isEnabled()) {
            return chain.filter(exchange);
        }

        String path = exchange.getRequest().getPath().value();
        String tenant = exchange.getRequest().getHeaders().getFirst("X-MF-TENANT");

        if (path.startsWith("/v1/chat/completions") && tenant != null) {
            return DataBufferUtils.join(exchange.getRequest().getBody())
                .flatMap(buffer -> {
                    byte[] bodyBytes = new byte[buffer.readableByteCount()];
                    buffer.read(bodyBytes);
                    DataBufferUtils.release(buffer);
                    String requestBody = new String(bodyBytes, StandardCharsets.UTF_8);

                    log.debug("Captured request body ({} chars)", requestBody.length());

                    return validationService.validateContent(requestBody, tenant, true, exchange.getRequest().getHeaders())
                        .flatMap(unsafeJson -> {
                            if (!unsafeJson.isEmpty()) {
                                log.warn("Blocking unsafe request — returning validation service JSON");
                                return writeJsonResponse(exchange.getResponse(), unsafeJson);
                            }

                            // Re-inject body for downstream processing
                            ServerHttpRequest mutatedRequest = createMutatedRequest(exchange, bodyBytes);
                            ServerHttpResponseDecorator decoratedResponse = createDecoratedResponse(exchange, tenant);

                            return chain.filter(exchange.mutate()
                                    .request(mutatedRequest)
                                    .response(decoratedResponse)
                                    .build());
                        });
                });
        }

        return chain.filter(exchange);
    }

    private ServerHttpRequest createMutatedRequest(ServerWebExchange exchange, byte[] bodyBytes) {
        return new ServerHttpRequestDecorator(exchange.getRequest()) {
            @Override
            public Flux<DataBuffer> getBody() {
                DataBufferFactory factory = exchange.getResponse().bufferFactory();
                return Flux.just(factory.wrap(bodyBytes));
            }
        };
    }

    private ServerHttpResponseDecorator createDecoratedResponse(ServerWebExchange exchange, String tenant) {
        return new ServerHttpResponseDecorator(exchange.getResponse()) {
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
    }

    private Flux<DataBuffer> validateJsonResponse(Publisher<? extends DataBuffer> body,
                                                  ServerWebExchange exchange,
                                                  String tenant) {
        if (!validationService.shouldValidate(false)) {
            return Flux.from(body);
        }

        DataBufferFactory bufferFactory = exchange.getResponse().bufferFactory();

        return DataBufferUtils.join(body)
            .flatMapMany(buffer -> {
                byte[] bodyBytes = new byte[buffer.readableByteCount()];
                buffer.read(bodyBytes);
                DataBufferUtils.release(buffer);

                String fullBody = new String(bodyBytes, StandardCharsets.UTF_8);
                log.debug("Captured full JSON response ({} chars)", fullBody.length());

                return validationService.validateContent(fullBody, tenant, false, exchange.getRequest().getHeaders())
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

    private Flux<DataBuffer> validateSseStream(Publisher<? extends DataBuffer> body,
                                               ServerWebExchange exchange,
                                               String tenant) {
        if (!validationService.shouldValidate(false)) {
            return Flux.from(body);
        }

        DataBufferFactory bufferFactory = exchange.getResponse().bufferFactory();
        AtomicBoolean shouldStop = new AtomicBoolean(false);

        return Flux.from(body)
            .takeUntil(item -> shouldStop.get())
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

                return validationService.validateContent(chunk, tenant, false, exchange.getRequest().getHeaders())
                    .flatMap(filtered -> {
                        if (!filtered.isEmpty()) {
                            log.warn("Unsafe SSE chunk detected — sending final content_filter event");
                            shouldStop.set(true);

                            String finalEvent = validationService.buildContentFilterEvent(filtered);
                            return Mono.just(bufferFactory.wrap(finalEvent.getBytes(StandardCharsets.UTF_8)));
                        }
                        return Mono.just(bufferFactory.wrap(bodyBytes));
                    })
                    .onErrorResume(ex -> {
                        log.error("Validation error while processing SSE chunk: {}", ex.getMessage());
                        return Mono.just(bufferFactory.wrap(bodyBytes));
                    });
            })
            .doOnComplete(() -> log.debug("SSE stream processing completed"))
            .doOnError(ex -> log.error("Error in SSE stream processing: {}", ex.getMessage()));
    }

    private Mono<Void> writeJsonResponse(ServerHttpResponse response, String json) {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        DataBuffer buffer = response.bufferFactory().wrap(bytes);
        response.getHeaders().setContentType(MediaType.APPLICATION_JSON);
        response.setStatusCode(HttpStatus.OK);
        return response.writeWith(Mono.just(buffer));
    }
}