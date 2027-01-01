package com.aytmatech.querier.ai.client;

import com.aytmatech.querier.ai.AiCapabilities;
import com.aytmatech.querier.ai.AiClient;
import com.aytmatech.querier.ai.AiEndpoint;
import com.aytmatech.querier.ai.AiRequest;
import com.aytmatech.querier.ai.AiResponse;
import com.aytmatech.querier.ai.error.AiErrorCategory;
import com.aytmatech.querier.ai.error.AiException;
import com.aytmatech.querier.ai.util.HttpUtils;
import com.aytmatech.querier.ai.util.JsontUtils;
import com.fasterxml.jackson.core.JacksonException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/**
 * Default {@link AiClient} implementation that communicates with any endpoint exposing an
 * OpenAI-compatible Chat Completions API.
 *
 * <h2>Native Function Calling</h2>
 *
 * <p>When {@link AiRequest#tools()} is non-empty this client serialises them as the {@code tools}
 * array and omits {@code response_format} (the two are mutually exclusive on OpenAI-compatible
 * endpoints). The response parser reads {@code message.tool_calls} when present and populates
 * {@link AiResponse#toolCalls()}.
 *
 * <h2>Thread Safety</h2>
 *
 * <p>Fully thread-safe. All per-call state is method-local; shared fields are immutable after
 * construction or backed by thread-safe types ({@link HttpClient}, {@link ObjectMapper}).
 *
 * <h2>HTTP/2 Multiplexing</h2>
 *
 * <p>The underlying {@link HttpClient} prefers HTTP/2 so that concurrent requests from parallel
 * agent branches share one multiplexed TCP connection.
 */
public final class OpenAiCompatibleClient implements AiClient {

  private static final String CHAT_COMPLETIONS_PATH = "/chat/completions";
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private final AiEndpoint endpoint;
  private final AiCapabilities capabilities;
  private final HttpClient httpClient;
  private final String completionsUrl;
  private final Map<String, String> staticHeaders;

  /**
   * Default AiClient implementation that communicates with any endpoint exposing an
   * OpenAI-compatible Chat Completions API.
   *
   * @param endpoint the endpoint to send requests to
   * @param capabilities the capabilities of the endpoint
   */
  public OpenAiCompatibleClient(AiEndpoint endpoint, AiCapabilities capabilities) {
    this.endpoint = Objects.requireNonNull(endpoint, "endpoint");
    this.capabilities = Objects.requireNonNull(capabilities, "capabilities");

    this.completionsUrl = endpoint.baseUrl().replaceAll("/+$", "") + CHAT_COMPLETIONS_PATH;

    Map<String, String> headers = new LinkedHashMap<>();
    headers.put("Content-Type", "application/json");
    headers.put("Authorization", "Bearer " + endpoint.apiKey());
    headers.putAll(endpoint.headers());
    this.staticHeaders = Collections.unmodifiableMap(headers);

    this.httpClient =
        HttpClient.newBuilder()
            .connectTimeout(endpoint.connectTimeout())
            .proxy(endpoint.proxySelector())
            .version(HttpClient.Version.HTTP_2)
            .build();
  }

  @Override
  public AiCapabilities capabilities() {
    return capabilities;
  }

  @Override
  public AiResponse send(AiRequest request) throws AiException {
    checkCapabilities(request);
    String body = buildRequestBody(request);
    HttpRequest httpRequest =
        HttpUtils.buildHttpRequest(
            completionsUrl, "POST", body, endpoint.requestTimeout(), staticHeaders);
    HttpResponse<String> response;
    try {
      response = httpClient.send(httpRequest, HttpResponse.BodyHandlers.ofString());
    } catch (HttpTimeoutException e) {
      throw new AiException(AiErrorCategory.TIMEOUT, "Request timed out", e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AiException(AiErrorCategory.ENDPOINT_UNAVAILABLE, "Request was interrupted", e);
    } catch (IOException e) {
      throw new AiException(
          AiErrorCategory.ENDPOINT_UNAVAILABLE,
          "Failed to reach endpoint: " + endpoint.baseUrl(),
          e);
    }
    return parseResponse(response);
  }

  @Override
  public CompletableFuture<AiResponse> sendAsync(AiRequest request) throws AiException {
    checkCapabilities(request);
    String body = buildRequestBody(request);
    HttpRequest httpRequest =
        HttpUtils.buildHttpRequest(
            completionsUrl, "POST", body, endpoint.requestTimeout(), staticHeaders);
    return httpClient
        .sendAsync(httpRequest, HttpResponse.BodyHandlers.ofString())
        .handle(
            (response, ex) -> {
              if (ex != null) throw wrapAsyncThrowable(ex);
              return parseResponse(response);
            });
  }

  private void checkCapabilities(AiRequest request) throws AiException {
    if (!capabilities.chatCompletions()) {
      throw new AiException(
          AiErrorCategory.UNSUPPORTED_CAPABILITY,
          "Chat completions are not enabled for this endpoint");
    }
    if (request.structuredOutput() && !capabilities.structuredOutput()) {
      throw new AiException(
          AiErrorCategory.UNSUPPORTED_CAPABILITY,
          "Structured output was requested but is not enabled for this endpoint");
    }
  }

  private AiException wrapAsyncThrowable(Throwable ex) {
    Throwable cause =
        ex instanceof CompletionException && ex.getCause() != null ? ex.getCause() : ex;
    if (cause instanceof AiException ae) return ae;
    if (cause instanceof HttpTimeoutException)
      return new AiException(AiErrorCategory.TIMEOUT, "Request timed out", cause);
    if (cause instanceof InterruptedException) {
      Thread.currentThread().interrupt();
      return new AiException(
          AiErrorCategory.ENDPOINT_UNAVAILABLE, "Request was interrupted", cause);
    }
    if (cause instanceof IOException)
      return new AiException(
          AiErrorCategory.ENDPOINT_UNAVAILABLE,
          "Failed to reach endpoint: " + endpoint.baseUrl(),
          cause);
    return new AiException(
        AiErrorCategory.ENDPOINT_UNAVAILABLE,
        "Unexpected error communicating with endpoint: " + cause.getMessage(),
        cause);
  }

  private String buildRequestBody(AiRequest request) {
    try {
      ObjectNode root = MAPPER.createObjectNode();
      root.put("model", request.model() != null ? request.model() : endpoint.model());

      ArrayNode msgs = root.putArray("messages");
      for (AiRequest.Message m : request.messages()) {
        ObjectNode msg = msgs.addObject();
        msg.put("role", m.role());

        if (m.isToolCallMessage()) {
          msg.putNull("content");
          ArrayNode toolCallsArray = msg.putArray("tool_calls");
          for (AiRequest.Message.ToolCallSpec spec : m.toolCalls()) {
            ObjectNode tcNode = toolCallsArray.addObject();
            tcNode.put("id", spec.id());
            tcNode.put("type", "function");
            ObjectNode funcNode = tcNode.putObject("function");
            funcNode.put("name", spec.functionName());
            funcNode.put("arguments", spec.argumentsJson());
          }

        } else if (m.isToolResultMessage()) {
          m.toolCallId().ifPresent(id -> msg.put("tool_call_id", id));
          msg.put("content", m.content() != null ? m.content() : "");

        } else {
          msg.put("content", m.content() != null ? m.content() : "");
        }
      }

      if (request.temperature() != null) root.put("temperature", request.temperature());
      if (request.maxTokens() != null) root.put("max_tokens", request.maxTokens());

      if (!request.tools().isEmpty()) {
        ArrayNode toolsArray = root.putArray("tools");
        for (AiRequest.Tool tool : request.tools()) {
          ObjectNode toolNode = toolsArray.addObject();
          toolNode.put("type", "function");
          ObjectNode funcNode = toolNode.putObject("function");
          funcNode.put("name", tool.name());
          funcNode.put("description", tool.description());
          funcNode.set("parameters", MAPPER.readTree(tool.parametersJsonSchema()));
        }
        if (request.parallelToolCalls() != null) {
          root.put("parallel_tool_calls", request.parallelToolCalls());
        }
      } else if (request.structuredOutput()) {
        if (request.jsonSchema() != null) {
          ObjectNode responseFormat = root.putObject("response_format");
          responseFormat.put("type", "json_schema");
          ObjectNode schemaWrapper = responseFormat.putObject("json_schema");
          schemaWrapper.put("name", "querier_response");
          schemaWrapper.put("strict", true);
          schemaWrapper.set("schema", MAPPER.readTree(request.jsonSchema()));
        } else {
          ObjectNode responseFormat = root.putObject("response_format");
          responseFormat.put("type", "json_object");
        }
      }

      return MAPPER.writeValueAsString(root);
    } catch (JacksonException e) {
      throw new AiException(AiErrorCategory.CONFIGURATION, "Failed to serialise request body", e);
    }
  }

  private AiResponse parseResponse(HttpResponse<String> response) {
    int status = response.statusCode();

    if (status == 401 || status == 403) {
      throw new AiException(
          AiErrorCategory.AUTHENTICATION,
          "Authentication rejected by endpoint (HTTP " + status + ")");
    }
    if (status == 429) {
      throw new AiException(
          AiErrorCategory.RATE_LIMIT, "Rate limit reached (HTTP 429). Retry after a backoff.");
    }
    if (status < 200 || status >= 300) {
      String detail = extractErrorMessage(response.body());
      throw new AiException(
          AiErrorCategory.PROVIDER_ERROR,
          "Endpoint returned HTTP " + status + (detail != null ? ": " + detail : ""));
    }

    try {
      JsonNode root = MAPPER.readTree(response.body());
      JsonNode choices = root.path("choices");
      if (!choices.isArray() || choices.isEmpty()) {
        throw new AiException(AiErrorCategory.MALFORMED_RESPONSE, "Response contained no choices");
      }

      JsonNode first = choices.get(0);
      JsonNode messageNode = first.path("message");
      String text =
          messageNode.path("content").isNull() ? null : messageNode.path("content").asText(null);
      String finishReason = first.path("finish_reason").asText(null);

      AiResponse.Builder rb = AiResponse.builder().text(text).finishReason(finishReason);

      JsonNode toolCallsNode = messageNode.path("tool_calls");
      if (toolCallsNode.isArray() && !toolCallsNode.isEmpty()) {
        for (JsonNode tcNode : toolCallsNode) {
          String id = tcNode.path("id").asText(null);
          String funcName = tcNode.path("function").path("name").asText(null);
          String argsJson = tcNode.path("function").path("arguments").asText(null);
          if (id != null && funcName != null) {
            Map<String, Object> args = parseJsonObjectToMap(argsJson);
            rb.toolCall(id, funcName, args);
          }
        }
      } else {
        if (JsontUtils.isValidJson(text) && capabilities.structuredOutput()) {
          rb.structuredContent(text);
        }
      }

      JsonNode usage = root.path("usage");
      if (usage.has("prompt_tokens")) rb.inputTokens(usage.get("prompt_tokens").asInt());
      if (usage.has("completion_tokens")) rb.outputTokens(usage.get("completion_tokens").asInt());

      return rb.build();
    } catch (AiException e) {
      throw e;
    } catch (Exception e) {
      throw new AiException(
          AiErrorCategory.MALFORMED_RESPONSE, "Failed to parse endpoint response", e);
    }
  }

  /**
   * Parses a JSON object string (the {@code function.arguments} field from a tool call) into a
   * typed value map suitable for {@link com.aytmatech.querier.ai.dispatch.QueryDispatcher}.
   */
  private Map<String, Object> parseJsonObjectToMap(String jsonStr) {
    Map<String, Object> map = new LinkedHashMap<>();
    if (jsonStr == null || jsonStr.isBlank()) return map;
    try {
      JsonNode node = MAPPER.readTree(jsonStr);
      if (!node.isObject()) return map;
      node.properties()
          .iterator()
          .forEachRemaining(
              e -> {
                JsonNode v = e.getValue();
                Object value;
                if (v.isNull()) value = null;
                else if (v.isBoolean()) value = v.asBoolean();
                else if (v.isInt()) value = v.asInt();
                else if (v.isLong()) value = v.asLong();
                else if (v.isDouble() || v.isFloat()) value = v.asDouble();
                else if (v.isNumber()) value = v.numberValue();
                else value = v.asText();
                map.put(e.getKey(), value);
              });
    } catch (Exception ignored) {
      // best-effort; return empty map on parse failure
    }
    return map;
  }

  private String extractErrorMessage(String body) {
    try {
      JsonNode root = MAPPER.readTree(body);
      JsonNode error = root.path("error");
      if (error.has("message")) return error.get("message").asText();
    } catch (JacksonException ignored) {
    }
    return body;
  }
}
