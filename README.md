# Content Filter for Azure OpenAI SSE Streams

This implementation provides a reactive content filter for Azure OpenAI endpoints that validates both request and response bodies using an external AI Trust Validation service.

## Key Features

- **Reactive Stream Processing**: Uses Spring WebFlux for non-blocking stream processing
- **SSE Stream Validation**: Validates Server-Sent Events (SSE) chunks in real-time
- **Request/Response Validation**: Validates both incoming requests and outgoing responses
- **Configurable**: Highly configurable through application properties
- **Error Resilient**: Continues processing on validation service errors
- **Resource Management**: Proper DataBuffer lifecycle management

## Architecture

### Components

1. **ContentFilterFinal**: Main WebFilter that intercepts HTTP requests/responses
2. **StreamValidationService**: Service for validating content with retry logic
3. **StreamValidationConfig**: Configuration properties for the validation service

### Flow

1. **Request Validation**: 
   - Intercepts incoming requests to `/v1/chat/completions`
   - Validates request body using external validation service
   - Blocks unsafe requests immediately

2. **Response Validation**:
   - **JSON Responses**: Validates complete response body
   - **SSE Streams**: Validates each chunk as it flows through
   - Stops stream and sends content filter event when unsafe content detected

## Key Improvements

### 1. Better Stream Termination
- Uses `AtomicBoolean` for immediate stream stopping
- Proper cleanup of DataBuffers
- Clear completion signals

### 2. Enhanced Error Handling
- Retry logic with exponential backoff
- Timeout configuration
- Graceful degradation on validation service errors

### 3. Resource Management
- Proper DataBuffer release in all scenarios
- Memory-efficient stream processing
- Bounded elastic scheduler for I/O operations

### 4. Configuration
- Externalized configuration
- Environment-specific settings
- Runtime enable/disable capability

## Configuration

```yaml
ai-trust-service:
  host: ai-trust-service.ai-trust-service.svc.cluster.local
  port: 8000
  protocol: http
  base-path: /api/v1
  enabled: true
  timeout-seconds: 30
  max-retries: 3
  buffer-size: 8192
  validate-chunks: true
  validate-full-response: true
```

## Usage

1. **Enable the filter**: Set `ai-trust-service.enabled=true`
2. **Configure validation service**: Update host, port, and base-path
3. **Set tenant header**: Ensure `X-MF-TENANT` header is present in requests
4. **Monitor logs**: Check logs for validation events and errors

## SSE Stream Handling

The filter handles SSE streams by:

1. **Intercepting each chunk** as it flows through the response
2. **Validating content** using the external validation service
3. **Stopping the stream** immediately when unsafe content is detected
4. **Sending a final event** with content filter results

### Example SSE Event
```
data: {"choices":[{"content_filter_results":{"filtered":true,"reason":"unsafe_content"},"delta":{},"finish_reason":"content_filter"}]}
```

## Error Scenarios

- **Validation Service Down**: Continues processing, logs errors
- **Network Timeouts**: Retries with exponential backoff
- **Invalid JSON**: Logs warning, continues with original content
- **Memory Issues**: Proper DataBuffer cleanup

## Performance Considerations

- Uses bounded elastic scheduler for I/O operations
- Configurable buffer sizes
- Non-blocking stream processing
- Minimal memory footprint

## Monitoring

Enable debug logging to monitor:
- Request/response interception
- Validation service calls
- Stream processing events
- Error conditions

```yaml
logging:
  level:
    com.modelfabric.service.server.config: DEBUG
```