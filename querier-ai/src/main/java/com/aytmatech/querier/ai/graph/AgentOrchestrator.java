package com.aytmatech.querier.ai.graph;

import com.aytmatech.querier.ai.AiClient;
import com.aytmatech.querier.ai.AiRequest;
import com.aytmatech.querier.ai.AiResponse;
import com.aytmatech.querier.ai.agent.AgentLoop;
import com.aytmatech.querier.ai.agent.AgentRequest;
import com.aytmatech.querier.ai.agent.AgentResult;
import com.aytmatech.querier.ai.orchestration.AgentCallTrace;
import com.aytmatech.querier.ai.orchestration.AgentDefinition;
import com.aytmatech.querier.ai.orchestration.AgentRegistry;
import com.aytmatech.querier.ai.orchestration.OrchestrationContext;
import com.aytmatech.querier.ai.retry.RetryPolicy;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Runs the LLM coordination loop for an {@link OrchestratorGraphNode} using the native
 * function-calling protocol.
 *
 * <h2>Native Agent-as-Tool Protocol</h2>
 *
 * <p>Each specialist agent registered in the {@link AgentRegistry} is exposed to the orchestrator
 * LLM as a standard function/tool. The tool accepts a single {@code prompt} parameter — the focused
 * question the orchestrator wants answered. This is identical in structure to how {@link AgentLoop}
 * exposes query tools, making the entire agentic stack consistent with the OpenAI function-calling
 * standard.
 *
 * <p>Turn flow:
 *
 * <ol>
 *   <li>LLM receives conversation history + the agent tools array.
 *   <li>LLM responds with {@code tool_calls} naming agent(s) and their prompt arguments ({@code
 *       finish_reason: "tool_calls"}).
 *   <li>Each named agent is invoked via {@link AgentLoop}, producing an {@link AgentResult}.
 *   <li>Results are injected as {@code role: "tool"} messages, each linked by {@code tool_call_id}.
 *   <li>When the LLM has sufficient information it replies with plain text ({@code finish_reason:
 *       "stop"}) — that text is the final synthesised answer.
 * </ol>
 *
 * <p>Parallel agent calls happen naturally: when the LLM issues multiple {@code tool_calls} in one
 * response, they are executed concurrently via {@link CompletableFuture}. The {@link
 * OrchestratorGraphNode#allowParallel()} flag maps to {@code parallel_tool_calls: false} in the API
 * request, preventing the LLM from issuing simultaneous calls when sequential execution is
 * required.
 *
 * <p>Two execution modes:
 *
 * <ul>
 *   <li>{@link #run} — synchronous
 *   <li>{@link #runAsync} — fully non-blocking
 * </ul>
 */
final class AgentOrchestrator {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  /**
   * JSON Schema for the single parameter accepted by every agent tool. Each specialist agent takes
   * exactly one argument: the prompt the orchestrator wants it to answer.
   */
  private static final String AGENT_TOOL_PARAMETERS_SCHEMA =
      """
          {
            "type": "object",
            "properties": {
              "prompt": {
                "type": "string",
                "description": "The specific question or task for this specialist agent"
              }
            },
            "required": ["prompt"],
            "additionalProperties": false
          }
          """;

  /**
   * Orchestrator system prompt. Specialist agent details are communicated via the native {@code
   * tools} API field — no agent listings or format instructions are needed here.
   */
  private static final String ORCHESTRATOR_SYSTEM_PROMPT =
      """
          You are an orchestration agent. You coordinate specialist agents to answer complex questions.

          RULES:
          1. Call the available specialist agents to gather all information needed to answer the question.
          2. For independent sub-questions you may call multiple agents simultaneously.
          3. Only call an agent when you need data it specialises in.
          4. Do not call the same agent with the identical prompt more than once.
          5. When you have all the information needed, provide your final answer as plain text.
          """;

  private final AiClient client;
  private final RetryPolicy retryPolicy;

  AgentOrchestrator(AiClient client, RetryPolicy retryPolicy) {
    this.client = client;
    this.retryPolicy = retryPolicy;
  }

  OrchestratorNodeTrace run(
      String nodeId,
      OrchestratorGraphNode node,
      String effectivePrompt,
      OrchestrationContext context,
      AtomicInteger globalTurnCounter,
      int maxTotalAgentTurns,
      AgentGraphEventListener listener,
      String fallbackModel,
      Double fallbackTemp,
      Integer fallbackMaxTokens) {

    String systemPrompt = buildSystemPrompt(context);
    List<AiRequest.Message> history = new ArrayList<>();
    history.add(new AiRequest.Message(AiRequest.ROLE_SYSTEM, systemPrompt));
    history.add(new AiRequest.Message(AiRequest.ROLE_USER, effectivePrompt));

    List<AgentCallTrace> allCalls = new ArrayList<>();
    int callIndex = 0;
    int agentCallCount = 0;

    for (int turn = 0; turn < node.maxOrchestratorTurns(); turn++) {
      AiRequest aiReq =
          buildTurnRequest(history, node, fallbackModel, fallbackTemp, fallbackMaxTokens);

      AiResponse response;
      try {
        response = client.send(aiReq);
      } catch (Exception e) {
        return new OrchestratorNodeTrace(nodeId, allCalls, null);
      }

      if (response.hasToolCalls()) {
        int newCallCount = agentCallCount + response.toolCalls().size();
        if (newCallCount > node.maxAgentCalls() || globalTurnCounter.get() >= maxTotalAgentTurns) {
          return new OrchestratorNodeTrace(nodeId, allCalls, null);
        }
        agentCallCount = newCallCount;

        history.add(AiRequest.Message.toolCalls(buildToolCallSpecs(response.toolCalls())));

        List<AgentCallTrace> turnCalls;

        if (response.toolCalls().size() > 1 && node.allowParallel()) {
          final int startIdx = callIndex;
          callIndex += response.toolCalls().size();
          List<CompletableFuture<AgentCallTrace>> futures = new ArrayList<>();
          for (int i = 0; i < response.toolCalls().size(); i++) {
            final AiResponse.ToolCall tc = response.toolCalls().get(i);
            final int idx = startIdx + i;
            futures.add(
                CompletableFuture.supplyAsync(
                    () ->
                        executeAgentToolCallSync(
                            tc,
                            true,
                            idx,
                            node.subAgents(),
                            context,
                            globalTurnCounter,
                            fallbackModel,
                            fallbackTemp,
                            fallbackMaxTokens,
                            nodeId,
                            listener)));
          }
          try {
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
          } catch (Exception e) {
            return new OrchestratorNodeTrace(nodeId, allCalls, null);
          }
          turnCalls = futures.stream().map(CompletableFuture::join).toList();
        } else {
          List<AgentCallTrace> sequential = new ArrayList<>();
          for (AiResponse.ToolCall tc : response.toolCalls()) {
            sequential.add(
                executeAgentToolCallSync(
                    tc,
                    false,
                    callIndex++,
                    node.subAgents(),
                    context,
                    globalTurnCounter,
                    fallbackModel,
                    fallbackTemp,
                    fallbackMaxTokens,
                    nodeId,
                    listener));
          }
          turnCalls = sequential;
        }

        for (int i = 0; i < response.toolCalls().size(); i++) {
          history.add(
              AiRequest.Message.toolResult(
                  response.toolCalls().get(i).id(), agentResultContent(turnCalls.get(i))));
        }

        allCalls.addAll(turnCalls);
        turnCalls.forEach(c -> listener.onOrchestratorAgentCall(nodeId, c));
        continue;
      }

      String answer = response.text();
      if (answer != null && !answer.isBlank()) {
        return new OrchestratorNodeTrace(nodeId, allCalls, Optional.of(answer));
      }
      return new OrchestratorNodeTrace(nodeId, allCalls, null);
    }

    return new OrchestratorNodeTrace(nodeId, allCalls, null);
  }

  private AgentCallTrace executeAgentToolCallSync(
      AiResponse.ToolCall toolCall,
      boolean parallel,
      int callIndex,
      AgentRegistry registry,
      OrchestrationContext context,
      AtomicInteger globalTurnCounter,
      String fallbackModel,
      Double fallbackTemp,
      Integer fallbackMaxTokens,
      String orchestratorNodeId,
      AgentGraphEventListener listener) {

    String agentName = toolCall.name();
    String agentPrompt = extractPromptArg(toolCall);

    Optional<AgentDefinition> def = registry.resolve(agentName);
    if (def.isEmpty()) {
      AgentResult failed =
          AgentResult.builder()
              .prompt(agentPrompt)
              .issue(
                  "Agent '"
                      + agentName
                      + "' not found in registry. Available: "
                      + registry.definitions().stream().map(AgentDefinition::name).toList())
              .build();
      return new AgentCallTrace(agentName, agentPrompt, failed, parallel, callIndex);
    }

    String effectiveSubPrompt =
        context.isEmpty() ? agentPrompt : context.toPromptText() + "\n\n" + agentPrompt;

    AgentRequest subRequest =
        buildSubAgentRequest(
            def.get(), effectiveSubPrompt, fallbackModel, fallbackTemp, fallbackMaxTokens);

    AgentResult result = new AgentLoop(client, retryPolicy).run(subRequest);
    globalTurnCounter.addAndGet(result.turns().size());
    result.turns().forEach(t -> listener.onToolCall(orchestratorNodeId, t));

    return new AgentCallTrace(agentName, effectiveSubPrompt, result, parallel, callIndex);
  }

  /**
   * Runs the orchestrator loop asynchronously without blocking any thread during LLM calls.
   *
   * <p>Each orchestrator turn uses {@link AiClient#sendAsync}. When the LLM issues multiple tool
   * calls in one response, all sub-agents are invoked concurrently via {@link AgentLoop#runAsync} —
   * no threads are held idle during any network I/O.
   *
   * <p>The returned future never completes exceptionally — all errors become a trace with a null
   * answer.
   */
  CompletableFuture<OrchestratorNodeTrace> runAsync(
      String nodeId,
      OrchestratorGraphNode node,
      String effectivePrompt,
      OrchestrationContext context,
      AtomicInteger globalTurnCounter,
      int maxTotalAgentTurns,
      AgentGraphEventListener listener,
      String fallbackModel,
      Double fallbackTemp,
      Integer fallbackMaxTokens) {

    String systemPrompt = buildSystemPrompt(context);
    List<AiRequest.Message> history = new ArrayList<>();
    history.add(new AiRequest.Message(AiRequest.ROLE_SYSTEM, systemPrompt));
    history.add(new AiRequest.Message(AiRequest.ROLE_USER, effectivePrompt));
    List<AgentCallTrace> allCalls = new ArrayList<>();

    return runOrchestratorTurnAsync(
        nodeId,
        node,
        history,
        allCalls,
        0,
        0,
        context,
        globalTurnCounter,
        maxTotalAgentTurns,
        listener,
        fallbackModel,
        fallbackTemp,
        fallbackMaxTokens);
  }

  private CompletableFuture<OrchestratorNodeTrace> runOrchestratorTurnAsync(
      String nodeId,
      OrchestratorGraphNode node,
      List<AiRequest.Message> history,
      List<AgentCallTrace> allCalls,
      int turn,
      int agentCallCount,
      OrchestrationContext context,
      AtomicInteger globalTurnCounter,
      int maxTotalAgentTurns,
      AgentGraphEventListener listener,
      String fallbackModel,
      Double fallbackTemp,
      Integer fallbackMaxTokens) {

    if (turn >= node.maxOrchestratorTurns()) {
      return CompletableFuture.completedFuture(new OrchestratorNodeTrace(nodeId, allCalls, null));
    }

    AiRequest aiReq =
        buildTurnRequest(history, node, fallbackModel, fallbackTemp, fallbackMaxTokens);
    CompletableFuture<AiResponse> responseFuture;
    try {
      responseFuture = client.sendAsync(aiReq);
    } catch (Exception e) {
      return CompletableFuture.completedFuture(new OrchestratorNodeTrace(nodeId, allCalls, null));
    }

    return responseFuture
        .thenComposeAsync(
            response ->
                processOrchestratorTurnAsync(
                    response,
                    nodeId,
                    node,
                    history,
                    allCalls,
                    turn,
                    agentCallCount,
                    context,
                    globalTurnCounter,
                    maxTotalAgentTurns,
                    listener,
                    fallbackModel,
                    fallbackTemp,
                    fallbackMaxTokens))
        .exceptionally(ex -> new OrchestratorNodeTrace(nodeId, allCalls, null));
  }

  private CompletableFuture<OrchestratorNodeTrace> processOrchestratorTurnAsync(
      AiResponse response,
      String nodeId,
      OrchestratorGraphNode node,
      List<AiRequest.Message> history,
      List<AgentCallTrace> allCalls,
      int turn,
      int agentCallCount,
      OrchestrationContext context,
      AtomicInteger globalTurnCounter,
      int maxTotalAgentTurns,
      AgentGraphEventListener listener,
      String fallbackModel,
      Double fallbackTemp,
      Integer fallbackMaxTokens) {

    if (response.hasToolCalls()) {
      int newCallCount = agentCallCount + response.toolCalls().size();
      if (newCallCount > node.maxAgentCalls() || globalTurnCounter.get() >= maxTotalAgentTurns) {
        return CompletableFuture.completedFuture(new OrchestratorNodeTrace(nodeId, allCalls, null));
      }

      history.add(AiRequest.Message.toolCalls(buildToolCallSpecs(response.toolCalls())));

      int baseCallIndex = allCalls.size();
      List<CompletableFuture<AgentCallTrace>> futures = new ArrayList<>();
      for (int i = 0; i < response.toolCalls().size(); i++) {
        final AiResponse.ToolCall tc = response.toolCalls().get(i);
        final int idx = baseCallIndex + i;
        boolean parallel = response.toolCalls().size() > 1 && node.allowParallel();
        futures.add(
            executeAgentToolCallAsync(
                tc,
                parallel,
                idx,
                node.subAgents(),
                context,
                globalTurnCounter,
                fallbackModel,
                fallbackTemp,
                fallbackMaxTokens,
                nodeId,
                listener));
      }

      return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
          .thenComposeAsync(
              ignored -> {
                List<AgentCallTrace> turnCalls =
                    futures.stream().map(CompletableFuture::join).toList();

                for (int i = 0; i < response.toolCalls().size(); i++) {
                  history.add(
                      AiRequest.Message.toolResult(
                          response.toolCalls().get(i).id(), agentResultContent(turnCalls.get(i))));
                }

                allCalls.addAll(turnCalls);
                turnCalls.forEach(c -> listener.onOrchestratorAgentCall(nodeId, c));

                return runOrchestratorTurnAsync(
                    nodeId,
                    node,
                    history,
                    allCalls,
                    turn + 1,
                    newCallCount,
                    context,
                    globalTurnCounter,
                    maxTotalAgentTurns,
                    listener,
                    fallbackModel,
                    fallbackTemp,
                    fallbackMaxTokens);
              })
          .exceptionally(ex -> new OrchestratorNodeTrace(nodeId, allCalls, null));
    }

    String answer = response.text();
    if (answer != null && !answer.isBlank()) {
      return CompletableFuture.completedFuture(
          new OrchestratorNodeTrace(nodeId, allCalls, Optional.of(answer)));
    }
    return CompletableFuture.completedFuture(new OrchestratorNodeTrace(nodeId, allCalls, null));
  }

  private CompletableFuture<AgentCallTrace> executeAgentToolCallAsync(
      AiResponse.ToolCall toolCall,
      boolean parallel,
      int callIndex,
      AgentRegistry registry,
      OrchestrationContext context,
      AtomicInteger globalTurnCounter,
      String fallbackModel,
      Double fallbackTemp,
      Integer fallbackMaxTokens,
      String orchestratorNodeId,
      AgentGraphEventListener listener) {

    String agentName = toolCall.name();
    String agentPrompt = extractPromptArg(toolCall);

    Optional<AgentDefinition> def = registry.resolve(agentName);
    if (def.isEmpty()) {
      AgentResult failed =
          AgentResult.builder()
              .prompt(agentPrompt)
              .issue(
                  "Agent '"
                      + agentName
                      + "' not found in registry. Available: "
                      + registry.definitions().stream().map(AgentDefinition::name).toList())
              .build();
      return CompletableFuture.completedFuture(
          new AgentCallTrace(agentName, agentPrompt, failed, parallel, callIndex));
    }

    String effectiveSubPrompt =
        context.isEmpty() ? agentPrompt : context.toPromptText() + "\n\n" + agentPrompt;

    AgentRequest subRequest =
        buildSubAgentRequest(
            def.get(), effectiveSubPrompt, fallbackModel, fallbackTemp, fallbackMaxTokens);

    return new AgentLoop(client, retryPolicy)
        .runAsync(subRequest)
        .thenApplyAsync(
            result -> {
              globalTurnCounter.addAndGet(result.turns().size());
              result.turns().forEach(t -> listener.onToolCall(orchestratorNodeId, t));
              return new AgentCallTrace(agentName, effectiveSubPrompt, result, parallel, callIndex);
            });
  }

  /**
   * Builds the system prompt. No agent descriptions are injected here — they are communicated via
   * the native {@code tools} array in the request.
   */
  private static String buildSystemPrompt(OrchestrationContext context) {
    if (context.isEmpty()) return ORCHESTRATOR_SYSTEM_PROMPT;
    return ORCHESTRATOR_SYSTEM_PROMPT + "\n" + context.toPromptText();
  }

  /**
   * Builds the {@link AiRequest} for one orchestrator turn. Specialist agents are sent as the
   * {@code tools} array; {@code response_format} is not set (mutually exclusive with tools). {@code
   * parallel_tool_calls} is set to {@code false} when {@link OrchestratorGraphNode#allowParallel()}
   * is {@code false}, preventing the LLM from issuing simultaneous agent calls.
   */
  private AiRequest buildTurnRequest(
      List<AiRequest.Message> history,
      OrchestratorGraphNode node,
      String fallbackModel,
      Double fallbackTemp,
      Integer fallbackMaxTokens) {

    List<AiRequest.Tool> agentTools = buildAgentTools(node.subAgents());

    AiRequest.Builder b =
        AiRequest.builder()
            .tools(agentTools)
            .temperature(
                coalesce(node.temperature(), fallbackTemp) != null
                    ? coalesce(node.temperature(), fallbackTemp)
                    : 0.0);

    if (!node.allowParallel()) {
      b.parallelToolCalls(false);
    }

    String model = coalesce(node.model(), fallbackModel);
    Integer maxTokens = coalesce(node.maxTokens(), fallbackMaxTokens);
    if (model != null && !model.isBlank()) b.model(model);
    if (maxTokens != null) b.maxTokens(maxTokens);

    history.forEach(b::message);
    return b.build();
  }

  /**
   * Converts each {@link AgentDefinition} in the registry into an {@link AiRequest.Tool}. Every
   * agent tool accepts exactly one parameter: {@code prompt}.
   */
  private static List<AiRequest.Tool> buildAgentTools(AgentRegistry registry) {
    return registry.definitions().stream()
        .map(def -> new AiRequest.Tool(def.name(), def.description(), AGENT_TOOL_PARAMETERS_SCHEMA))
        .toList();
  }

  /**
   * Builds the {@link AgentRequest} for a sub-agent invocation, applying model/temperature
   * fallbacks from the orchestrator node settings.
   */
  private AgentRequest buildSubAgentRequest(
      AgentDefinition def,
      String effectivePrompt,
      String fallbackModel,
      Double fallbackTemp,
      Integer fallbackMaxTokens) {

    AgentRequest.Builder b =
        AgentRequest.builder()
            .prompt(effectivePrompt)
            .catalog(def.agentRequest().catalog())
            .runner(def.agentRequest().runner())
            .maxTurns(def.agentRequest().maxTurns());

    String subModel = coalesce(def.agentRequest().model(), fallbackModel);
    Double subTemp = coalesce(def.agentRequest().temperature(), fallbackTemp);
    Integer subMaxTokens = coalesce(def.agentRequest().maxTokens(), fallbackMaxTokens);
    if (subModel != null) b.model(subModel);
    if (subTemp != null) b.temperature(subTemp);
    if (subMaxTokens != null) b.maxTokens(subMaxTokens);
    return b.build();
  }

  /**
   * Extracts the {@code prompt} argument from a tool call. The agent tool schema declares {@code
   * prompt} as the sole required parameter, so this value is always present when the LLM follows
   * the schema.
   */
  private static String extractPromptArg(AiResponse.ToolCall toolCall) {
    Object promptObj = toolCall.arguments().get("prompt");
    if (promptObj == null) return "";
    return String.valueOf(promptObj).trim();
  }

  /**
   * Converts parsed {@link AiResponse.ToolCall}s to {@link AiRequest.Message.ToolCallSpec}s for
   * injection into the conversation history as an assistant tool-call message.
   */
  private static List<AiRequest.Message.ToolCallSpec> buildToolCallSpecs(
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

  /**
   * Builds the tool result content string from an agent call trace. On success this is the agent's
   * synthesised answer; on failure it is a structured error message. This content is injected as
   * {@code role: "tool"} so the orchestrator LLM can reason about failures and decide how to
   * proceed.
   */
  private static String agentResultContent(AgentCallTrace trace) {
    if (trace.isValid()) {
      return trace.answer().orElse("[no answer produced]");
    }
    return "ERROR: Agent '"
        + trace.agentName()
        + "' failed: "
        + String.join("; ", trace.result().issues());
  }

  private static <T> T coalesce(T first, T second) {
    return first != null ? first : second;
  }
}
