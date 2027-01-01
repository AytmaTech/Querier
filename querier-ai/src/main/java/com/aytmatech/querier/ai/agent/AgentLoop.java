package com.aytmatech.querier.ai.agent;

import com.aytmatech.querier.Select;
import com.aytmatech.querier.ai.AiClient;
import com.aytmatech.querier.ai.AiRequest;
import com.aytmatech.querier.ai.AiResponse;
import com.aytmatech.querier.ai.catalog.ToolDefinition;
import com.aytmatech.querier.ai.dispatch.DispatchResult;
import com.aytmatech.querier.ai.dispatch.QueryDispatcher;
import com.aytmatech.querier.ai.retry.RetryPolicy;
import com.fasterxml.jackson.core.JacksonException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/**
 * Runs the multi-turn tool-calling conversation loop for {@link AgentRequest}.
 *
 * <h2>Native Function Calling</h2>
 *
 * <p>This implementation uses the OpenAI native function-calling protocol:
 *
 * <ol>
 *   <li>Tool definitions are sent as the {@code tools} array — not embedded in the system prompt.
 *   <li>When the LLM decides to call tools it responds with {@code finish_reason: "tool_calls"} and
 *       a {@code tool_calls} array; {@link AiResponse#hasToolCalls()} returns {@code true}.
 *   <li>Each tool call is dispatched through {@link QueryDispatcher}, executed via the {@link
 *       com.aytmatech.querier.QueryRunner}, and the result is injected as a {@link
 *       AiRequest#ROLE_TOOL} message linked by the matching {@code tool_call_id}.
 *   <li>When the LLM replies with plain text ({@code finish_reason: "stop"}), that text is the
 *       final answer.
 * </ol>
 *
 * <p>Two execution modes are provided:
 *
 * <ul>
 *   <li>{@link #run} — synchronous; blocks the calling thread between LLM calls.
 *   <li>{@link #runAsync} — fully non-blocking; each LLM call uses {@link AiClient#sendAsync} and
 *       turns are chained via {@code thenComposeAsync}.
 * </ul>
 */
public final class AgentLoop {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final int MAX_ROWS_TO_LLM = 200;

  /**
   * System prompt for the agent. No tool descriptions needed here — they are communicated via the
   * native {@code tools} API field, which the model understands more reliably than text embedded in
   * the system prompt.
   */
  private static final String AGENT_SYSTEM_PROMPT =
      """
              You are a data query agent. You answer questions by calling the available query tools \
              to retrieve data, then synthesising a final answer from the results.

              RULES:
              1. Call tools to gather all data needed to answer the question.
              2. When you have enough data, provide your final answer as a plain text response.
              3. Never call the same tool with identical arguments more than once.
              4. If a tool call returns an error, adjust your approach and try a different call \
              or give a best-effort answer from the data you have.
              """;

  private final AiClient client;
  private final RetryPolicy retryPolicy;

  /**
   * Agent loop constructor.
   *
   * @param client the {@link AiClient} to use for LLM calls
   * @param retryPolicy the {@link RetryPolicy} to use for LLM calls
   */
  public AgentLoop(AiClient client, RetryPolicy retryPolicy) {
    this.client = client;
    this.retryPolicy = retryPolicy;
  }

  /**
   * Runs the agent loop synchronously. Blocks the calling thread for each LLM call. Use in
   * synchronous flows; do not call from inside a {@link CompletableFuture} continuation on {@link
   * java.util.concurrent.ForkJoinPool#commonPool()} — use {@link #runAsync} there.
   *
   * @param request the agent request
   * @return the final answer text
   */
  public AgentResult run(AgentRequest request) {
    AgentResult.Builder result = AgentResult.builder().prompt(request.prompt());

    List<AiRequest.Message> history = new ArrayList<>();
    history.add(new AiRequest.Message(AiRequest.ROLE_SYSTEM, AGENT_SYSTEM_PROMPT));
    history.add(new AiRequest.Message(AiRequest.ROLE_USER, request.prompt()));

    for (int turn = 0; turn < request.maxTurns(); turn++) {
      AiRequest aiRequest = buildTurnRequest(history, request);
      AiResponse response;
      try {
        response = client.send(aiRequest);
      } catch (Exception e) {
        return result
            .issue("LLM call failed on turn " + (turn + 1) + ": " + e.getMessage())
            .build();
      }

      if (response.hasToolCalls()) {
        List<AiRequest.Message.ToolCallSpec> specs = buildToolCallSpecs(response.toolCalls());
        history.add(AiRequest.Message.toolCalls(specs));

        boolean fatalError = false;
        for (AiResponse.ToolCall toolCall : response.toolCalls()) {
          DispatchResult dispatch =
              QueryDispatcher.invokeWithArgs(
                  toolCall.name(), toolCall.arguments(), request.catalog());

          if (!dispatch.isValid()) {
            String errorContent = "ERROR: " + String.join("; ", dispatch.issues());
            history.add(AiRequest.Message.toolResult(toolCall.id(), errorContent));
            if (!retryPolicy.isEnabled()) {
              dispatch.issues().forEach(result::issue);
              fatalError = true;
            }
            continue;
          }

          Select query = dispatch.query().orElseThrow();
          List<Map<String, Object>> rows;
          try {
            rows = request.runner().run(query);
            if (rows.size() > MAX_ROWS_TO_LLM) rows = rows.subList(0, MAX_ROWS_TO_LLM);
          } catch (Exception e) {
            String errorContent = "ERROR: QueryRunner failed: " + e.getMessage();
            history.add(AiRequest.Message.toolResult(toolCall.id(), errorContent));
            return result
                .issue(
                    "QueryRunner failed for tool '"
                        + toolCall.name()
                        + "' on turn "
                        + (turn + 1)
                        + ": "
                        + e.getMessage())
                .build();
          }

          result.turn(new AgentTurn(toolCall.name(), toolCall.arguments(), query, rows));
          history.add(AiRequest.Message.toolResult(toolCall.id(), serialiseRows(rows)));
        }

        if (fatalError) return result.build();
        continue;
      }

      String answer = response.text();
      if (answer == null || answer.isBlank()) {
        return result.issue("LLM returned empty response on turn " + (turn + 1)).build();
      }
      return result.answer(answer).build();
    }

    return result
        .issue(
            "Agent reached the maxTurns limit ("
                + request.maxTurns()
                + ") without providing a final answer")
        .build();
  }

  /**
   * Runs the agent loop asynchronously without blocking any thread during LLM calls. Each LLM turn
   * uses {@link AiClient#sendAsync}; turns are chained with {@code thenComposeAsync}. Use this in
   * async graph execution.
   *
   * <p>The returned future never completes exceptionally — all errors are captured as {@link
   * AgentResult#issues()}.
   *
   * @param request the agent request
   * @return a future that completes with the final answer text
   */
  public CompletableFuture<AgentResult> runAsync(AgentRequest request) {
    AgentResult.Builder result = AgentResult.builder().prompt(request.prompt());
    List<AiRequest.Message> history = new ArrayList<>();
    history.add(new AiRequest.Message(AiRequest.ROLE_SYSTEM, AGENT_SYSTEM_PROMPT));
    history.add(new AiRequest.Message(AiRequest.ROLE_USER, request.prompt()));
    return runTurnAsync(request, result, history, 0);
  }

  private CompletableFuture<AgentResult> runTurnAsync(
      AgentRequest request, AgentResult.Builder result, List<AiRequest.Message> history, int turn) {

    if (turn >= request.maxTurns()) {
      return CompletableFuture.completedFuture(
          result
              .issue(
                  "Agent reached the maxTurns limit ("
                      + request.maxTurns()
                      + ") without providing a final answer")
              .build());
    }

    AiRequest aiRequest = buildTurnRequest(history, request);
    CompletableFuture<AiResponse> responseFuture;
    try {
      responseFuture = client.sendAsync(aiRequest);
    } catch (Exception e) {
      return CompletableFuture.completedFuture(
          result.issue("LLM call failed on turn " + (turn + 1) + ": " + e.getMessage()).build());
    }

    return responseFuture
        .thenComposeAsync(response -> processTurnAsync(response, request, result, history, turn))
        .exceptionally(
            ex -> {
              Throwable cause =
                  ex instanceof CompletionException && ex.getCause() != null ? ex.getCause() : ex;
              return result
                  .issue("LLM call failed on turn " + (turn + 1) + ": " + cause.getMessage())
                  .build();
            });
  }

  private CompletableFuture<AgentResult> processTurnAsync(
      AiResponse response,
      AgentRequest request,
      AgentResult.Builder result,
      List<AiRequest.Message> history,
      int turn) {

    if (response.hasToolCalls()) {
      List<AiRequest.Message.ToolCallSpec> specs = buildToolCallSpecs(response.toolCalls());
      history.add(AiRequest.Message.toolCalls(specs));

      boolean fatalError = false;
      for (AiResponse.ToolCall toolCall : response.toolCalls()) {
        DispatchResult dispatch =
            QueryDispatcher.invokeWithArgs(
                toolCall.name(), toolCall.arguments(), request.catalog());

        if (!dispatch.isValid()) {
          String errorContent = "ERROR: " + String.join("; ", dispatch.issues());
          history.add(AiRequest.Message.toolResult(toolCall.id(), errorContent));
          if (!retryPolicy.isEnabled()) {
            dispatch.issues().forEach(result::issue);
            fatalError = true;
          }
          continue;
        }

        Select query = dispatch.query().orElseThrow();
        List<Map<String, Object>> rows;
        try {
          rows = request.runner().run(query);
          if (rows.size() > MAX_ROWS_TO_LLM) rows = rows.subList(0, MAX_ROWS_TO_LLM);
        } catch (Exception e) {
          history.add(
              AiRequest.Message.toolResult(
                  toolCall.id(), "ERROR: QueryRunner failed: " + e.getMessage()));
          return CompletableFuture.completedFuture(
              result
                  .issue(
                      "QueryRunner failed for tool '"
                          + toolCall.name()
                          + "' on turn "
                          + (turn + 1)
                          + ": "
                          + e.getMessage())
                  .build());
        }

        result.turn(new AgentTurn(toolCall.name(), toolCall.arguments(), query, rows));
        history.add(AiRequest.Message.toolResult(toolCall.id(), serialiseRows(rows)));
      }

      if (fatalError) return CompletableFuture.completedFuture(result.build());
      return runTurnAsync(request, result, history, turn + 1);
    }

    String answer = response.text();
    if (answer == null || answer.isBlank()) {
      return CompletableFuture.completedFuture(
          result.issue("LLM returned empty response on turn " + (turn + 1)).build());
    }
    return CompletableFuture.completedFuture(result.answer(answer).build());
  }

  /**
   * Builds an {@link AiRequest} for one agent turn using the native function-calling protocol.
   * Tools are sent as the {@code tools} array; {@code response_format} is NOT set (the two are
   * mutually exclusive).
   */
  private AiRequest buildTurnRequest(List<AiRequest.Message> history, AgentRequest request) {
    List<AiRequest.Tool> tools =
        request.catalog().toolDefinitions().stream()
            .map(
                def ->
                    new AiRequest.Tool(def.name(), def.description(), def.parametersJsonSchema()))
            .toList();

    AiRequest.Builder builder =
        AiRequest.builder()
            .tools(tools)
            .temperature(request.temperature() != null ? request.temperature() : 0.0);

    if (request.model() != null && !request.model().isBlank()) builder.model(request.model());
    if (request.maxTokens() != null) builder.maxTokens(request.maxTokens());

    history.forEach(builder::message);
    return builder.build();
  }

  /**
   * Converts parsed {@link AiResponse.ToolCall}s into {@link AiRequest.Message.ToolCallSpec}s for
   * the history.
   */
  private List<AiRequest.Message.ToolCallSpec> buildToolCallSpecs(
      List<AiResponse.ToolCall> toolCalls) {
    List<AiRequest.Message.ToolCallSpec> specs = new ArrayList<>();
    for (AiResponse.ToolCall tc : toolCalls) {
      String argsJson;
      try {
        argsJson = MAPPER.writeValueAsString(tc.arguments());
      } catch (Exception e) {
        argsJson = "{}";
      }
      specs.add(new AiRequest.Message.ToolCallSpec(tc.id(), tc.name(), argsJson));
    }
    return specs;
  }

  private String serialiseRows(List<Map<String, Object>> rows) {
    try {
      return MAPPER.writeValueAsString(rows);
    } catch (Exception e) {
      return "[serialization error]";
    }
  }

  /**
   * Formats tool definitions as a JSON array string for embedding in system prompts. Used by the
   * text-based dispatch and dashboard flows in {@link com.aytmatech.querier.ai.QuerierAi}; the
   * agent loop itself no longer uses this method since tools are now sent via the native {@code
   * tools} API field.
   *
   * @param defs the tool definitions to format
   * @return a pretty-printed JSON array string
   */
  public static String formatToolDefinitions(List<ToolDefinition> defs) {
    try {
      ArrayNode array = MAPPER.createArrayNode();
      for (ToolDefinition def : defs) {
        ObjectNode node = MAPPER.createObjectNode();
        node.put("name", def.name());
        node.put("description", def.description());
        node.set("parameters", MAPPER.readTree(def.parametersJsonSchema()));
        array.add(node);
      }
      return MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(array);
    } catch (JacksonException e) {
      return "[]";
    }
  }
}
