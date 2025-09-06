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
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.http.server.reactive.ServerHttpRequestDecorator;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.http.server.reactive.ServerHttpResponseDecorator;
import org.springframework.lang.NonNull;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.nio.charset.StandardCharsets;

@Component
public class ContentFilter implements WebFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(ContentFilter.class);

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final WebClient validationServiceClient;
    private final boolean enabled;
    private final String validationServiceBasePath;
    private final ContentFilterService contentFilterService;

    public ContentFilter(WebClient.Builder webClientBuilder,
                         @Value("${ai-trust-service.host:localhost}") String host,
                         @Value("${ai-trust-service.port:18000}") int port,
                         @Value("${ai-trust-service.protocol:http}") String protocol,
                         @Value("${ai-trust-service.base-path:/api/v1}") String basePath,
                         @Value("${ai-trust-service.enabled:true}") boolean enabled,
                         ContentFilterService contentFilterService) {
        this.enabled = enabled;
        this.validationServiceBasePath = basePath;
        this.validationServiceClient = webClientBuilder
            .baseUrl(protocol + "://" + host + ":" + port)
            .build();
        this.contentFilterService = contentFilterService;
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

        if (path.startsWith("/v1/chat/completions") && tenant != null) {
            return DataBufferUtils.join(exchange.getRequest().getBody())
                .flatMap(buffer -> {
                    byte[] bodyBytes = new byte[buffer.readableByteCount()];
                    buffer.read(bodyBytes);
                    DataBufferUtils.release(buffer);
                    String requestBody = new String(bodyBytes, StandardCharsets.UTF_8);

                    return validateContent(requestBody, exchange, tenant, true)
                        .flatMap(unsafeJson -> {
                            if (!unsafeJson.isEmpty()) {
                                return writeJsonResponse(exchange.getResponse(), unsafeJson);
                            }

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
                                        return super.writeWith(validateJsonResponse(body, exchange, tenant));
                                    }
                                    return super.writeWith(body);
                                }

                                @Override
                                public @NonNull Mono<Void> writeAndFlushWith(@NonNull Publisher<? extends Publisher<? extends DataBuffer>> body) {
                                    MediaType contentType = getDelegate().getHeaders().getContentType();
                                    if (contentType != null && MediaType.TEXT_EVENT_STREAM.isCompatibleWith(contentType)) {
                                        Sinks.One<Boolean> stopSignal = Sinks.one();
                                        Flux<Publisher<? extends DataBuffer>> intercepted = Flux.from(body)
                                            .takeUntilOther(stopSignal.asMono())
                                            .map(p -> validateSseStream(p, exchange, tenant, stopSignal));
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

                return validateContent(fullBody, exchange, tenant, false)
                    .flatMapMany(result -> {
                        if (!result.isEmpty()) {
                            return Flux.just(bufferFactory.wrap(result.getBytes(StandardCharsets.UTF_8)));
                        }
                        return Flux.just(bufferFactory.wrap(bodyBytes));
                    })
                    .onErrorResume(ex -> Flux.just(bufferFactory.wrap(bodyBytes)));
            });
    }

    private Flux<DataBuffer> validateSseStream(Publisher<? extends DataBuffer> body,
                                               ServerWebExchange exchange,
                                               String tenant,
                                               Sinks.One<Boolean> stopSignal) {
        DataBufferFactory bufferFactory = exchange.getResponse().bufferFactory();

        return Flux.from(body)
            .takeUntilOther(stopSignal.asMono())
            .flatMapSequential(db -> {
                byte[] bodyBytes = new byte[db.readableByteCount()];
                db.read(bodyBytes);
                DataBufferUtils.release(db);

                String chunk = new String(bodyBytes, StandardCharsets.UTF_8);

                return validateContent(chunk, exchange, tenant, false)
                    .flatMap(filtered -> {
                        if (!filtered.isEmpty()) {
                            boolean first = stopSignal.tryEmitValue(true).isSuccess();
                            if (first) {
                                String finalEvent =
                                    "data: {\"choices\":[{\"content_filter_results\":" +
                                        filtered +
                                        ",\"delta\":{},\"finish_reason\":\"content_filter\"}]}\n\n";
                                return Mono.just(bufferFactory.wrap(finalEvent.getBytes(StandardCharsets.UTF_8)));
                            }
                            return Mono.empty();
                        }
                        return Mono.just(bufferFactory.wrap(bodyBytes));
                    })
                    .onErrorResume(ex -> Mono.empty());
            }, 1, 1);
    }

    private Mono<String> validateContent(String content, ServerWebExchange exchange, String tenant, boolean isRequest) {
        String validationUri = this.validationServiceBasePath + "/" + tenant + "/analyze";

        String payload;
        try {
            var requestJson = objectMapper.createObjectNode();
            requestJson.put("text", content);
            requestJson.put("source", isRequest ? "request" : "response");
            payload = objectMapper.writeValueAsString(requestJson);
        } catch (JsonProcessingException e) {
            return Mono.just("");
        }

        return this.validationServiceClient.post()
            .uri(validationUri)
            .contentType(MediaType.APPLICATION_JSON)
            .headers(h -> h.addAll(exchange.getRequest().getHeaders()))
            .bodyValue(payload)
            .retrieve()
            .bodyToMono(String.class)
            .map(contentFilterService::extractIfUnsafe)
            .defaultIfEmpty("")
            .onErrorReturn("");
    }

    private Mono<Void> writeJsonResponse(ServerHttpResponse response, String json) {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        DataBuffer buffer = response.bufferFactory().wrap(bytes);
        response.getHeaders().setContentType(MediaType.APPLICATION_JSON);
        response.setStatusCode(HttpStatus.OK);
        return response.writeWith(Mono.just(buffer));
    }
}

