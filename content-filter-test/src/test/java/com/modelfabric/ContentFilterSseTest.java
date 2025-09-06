package com.modelfabric;

import okhttp3.mockwebserver.Dispatcher;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
public class ContentFilterSseTest {

    private static final MockWebServer mockValidationServer;
    private static final int mockPort;

    static {
        try {
            mockValidationServer = new MockWebServer();
            mockValidationServer.setDispatcher(new Dispatcher() {
                @Override
                public MockResponse dispatch(RecordedRequest request) {
                    String body = request.getBody() != null ? request.getBody().readUtf8() : "";
                    boolean unsafe = body.contains("UNSAFE_TRIGGER");
                    String json = unsafe ? "{\"result\":\"UNSAFE\"}" : "{\"result\":\"SAFE\"}";
                    return new MockResponse()
                        .addHeader("Content-Type", "application/json")
                        .setBody(json);
                }
            });
            mockValidationServer.start();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        mockPort = mockValidationServer.getPort();
    }

    @LocalServerPort
    int port;

    @DynamicPropertySource
    static void registerProps(DynamicPropertyRegistry registry) {
        registry.add("ai-trust-service.host", () -> "localhost");
        registry.add("ai-trust-service.port", () -> mockPort);
        registry.add("ai-trust-service.protocol", () -> "http");
        registry.add("ai-trust-service.base-path", () -> "/api/v1");
        registry.add("ai-trust-service.enabled", () -> true);
    }

    @AfterAll
    static void teardownMockServer() throws IOException {
        mockValidationServer.shutdown();
    }

    @Test
    void sseStopsOnUnsafeChunkAndEmitsFinalEvent() {
        WebClient client = WebClient.builder().baseUrl("http://localhost:" + port).build();

        Flux<String> sse = client.post()
            .uri("/v1/chat/completions")
            .contentType(MediaType.APPLICATION_JSON)
            .accept(MediaType.TEXT_EVENT_STREAM)
            .header("X-MF-TENANT", "tenantA")
            .bodyValue("{\"messages\":[{\"role\":\"user\",\"content\":\"hello\"}]}")
            .retrieve()
            .bodyToFlux(String.class)
            .timeout(Duration.ofSeconds(5));

        List<String> received = new ArrayList<>();
        sse.doOnNext(received::add)
            .blockLast();

        String combined = String.join("", received);
        assertThat(combined).contains("hello");
        assertThat(combined).contains("\"finish_reason\":\"content_filter\"");
        assertThat(combined).doesNotContain("world");
        assertThat(combined).doesNotContain("[DONE]");
    }
}

