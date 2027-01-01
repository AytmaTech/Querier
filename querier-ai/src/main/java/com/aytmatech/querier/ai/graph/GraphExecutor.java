package com.aytmatech.querier.ai.graph;

import com.aytmatech.querier.ai.AiClient;
import com.aytmatech.querier.ai.agent.AgentLoop;
import com.aytmatech.querier.ai.agent.AgentRequest;
import com.aytmatech.querier.ai.orchestration.OrchestrationContext;
import com.aytmatech.querier.ai.retry.RetryPolicy;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Executes an {@link AgentGraph} by wiring {@link CompletableFuture}s in topological order.
 *
 * <h2>Execution Model</h2>
 *
 * <p>All execution paths go through {@link #runAsync}, which builds the full {@link
 * CompletableFuture} chain. The synchronous {@link #run} method simply calls {@code
 * runAsync(request).join()}.
 *
 * <p>Each graph node's future uses {@code thenComposeAsync}, which calls {@link AgentLoop#runAsync}
 * or {@link AgentOrchestrator#runAsync}. These async agent loops use {@link AiClient#sendAsync}
 * internally, so <strong>no pool thread is ever blocked on network I/O</strong>. Pool threads are
 * used only for fast synchronous work (JSON parsing, tool invocation, context building).
 *
 * <h2>Automatic Parallelism</h2>
 *
 * <p>Nodes whose predecessors have all completed are started concurrently — derived purely from the
 * graph's edge structure, with no explicit parallel/sequential flag.
 */
public final class GraphExecutor {

  private final AiClient client;
  private final RetryPolicy retryPolicy;

  /**
   * Creates a new executor with the given {@link AiClient} and {@link RetryPolicy}.
   *
   * @param client the AI client to use for LLM calls
   * @param retryPolicy the retry policy to use for LLM calls
   */
  public GraphExecutor(AiClient client, RetryPolicy retryPolicy) {
    this.client = client;
    this.retryPolicy = retryPolicy;
  }

  /**
   * Runs the graph synchronously by blocking until {@link #runAsync} completes. Use for {@code
   * QuerierAi.runGraph()}.
   *
   * @param request the graph execution request
   * @return the graph execution result
   */
  AgentGraphResult run(AgentGraphRequest request) {
    return runAsync(request).join();
  }

  /**
   * Runs the graph asynchronously. Returns immediately; execution proceeds via {@link
   * CompletableFuture} chains backed by Java's NIO event loop for HTTP I/O and {@link
   * java.util.concurrent.ForkJoinPool#commonPool()} for CPU-bound continuations.
   *
   * <p>The returned future never completes exceptionally — all errors are captured in {@link
   * AgentGraphResult#issues()}.
   *
   * <p>Use for {@code QuerierAi.runGraphAsync()} — no {@code supplyAsync} wrapper needed since this
   * method is already a proper async operation.
   *
   * @param request the graph execution request
   * @return a future that completes with the graph execution result
   */
  public CompletableFuture<AgentGraphResult> runAsync(AgentGraphRequest request) {
    AgentGraph graph = request.graph();
    OrchestrationContext staticCtx = request.context();
    AtomicInteger turnCounter = new AtomicInteger(0);
    AtomicBoolean turnLimitReached = new AtomicBoolean(false);

    ConcurrentHashMap<String, String> dynamicEntries = new ConcurrentHashMap<>();

    loadSessionMemory(request, dynamicEntries);

    Map<String, CompletableFuture<AgentNodeTrace>> nodeFutures = new LinkedHashMap<>();

    for (String nodeId : graph.topologicalOrder()) {
      List<String> predIds = new ArrayList<>(graph.predecessors(nodeId));
      List<CompletableFuture<AgentNodeTrace>> predFutures =
          predIds.stream().map(nodeFutures::get).toList();

      CompletableFuture<AgentNodeTrace> nodeFuture;

      if (predFutures.isEmpty()) {
        nodeFuture =
            executeNodeAsync(
                nodeId, graph, staticCtx, dynamicEntries, turnCounter, turnLimitReached, request);
      } else {
        nodeFuture =
            CompletableFuture.allOf(predFutures.toArray(new CompletableFuture[0]))
                .thenComposeAsync(
                    ignored -> {
                      List<AgentNodeTrace> predTraces =
                          predFutures.stream().map(CompletableFuture::join).toList();

                      if (request.failFast()) {
                        for (AgentNodeTrace trace : predTraces) {
                          if (!trace.isValid()) {
                            return CompletableFuture.completedFuture(
                                (AgentNodeTrace)
                                    new SkippedNodeTrace(nodeId, "upstream node failed"));
                          }
                        }
                      }

                      if (!anySatisfiedEdge(
                          nodeId, predIds, predTraces, graph, staticCtx, dynamicEntries)) {
                        return CompletableFuture.completedFuture(
                            (AgentNodeTrace)
                                new SkippedNodeTrace(
                                    nodeId, "no applicable conditional edge was satisfied"));
                      }

                      if (turnLimitReached.get()) {
                        return CompletableFuture.completedFuture(
                            (AgentNodeTrace)
                                new SkippedNodeTrace(
                                    nodeId,
                                    "maxTotalAgentTurns ("
                                        + request.maxTotalAgentTurns()
                                        + ") was reached"));
                      }

                      return executeNodeAsync(
                          nodeId,
                          graph,
                          staticCtx,
                          dynamicEntries,
                          turnCounter,
                          turnLimitReached,
                          request);
                    });
      }

      nodeFutures.put(nodeId, nodeFuture);
    }

    return nodeFutures
        .get(graph.endNodeId())
        .thenComposeAsync(
            ignored -> {
              AgentGraphResult.Builder result =
                  AgentGraphResult.builder().prompt(request.prompt()).endNodeId(graph.endNodeId());

              for (String nodeId : graph.topologicalOrder()) {
                result.trace(nodeFutures.get(nodeId).join());
              }

              if (turnLimitReached.get()) {
                result.issue(
                    "Execution was halted because maxTotalAgentTurns ("
                        + request.maxTotalAgentTurns()
                        + ") was exceeded");
              }

              AgentGraphResult finalResult = result.build();
              saveSessionMemory(request, finalResult);
              request.listener().onGraphCompleted(finalResult);
              return CompletableFuture.completedFuture(finalResult);
            });
  }

  /**
   * Dispatches to leaf or orchestrator async execution, fires listener events, and records the
   * node's answer in the dynamic context for downstream nodes.
   */
  private CompletableFuture<AgentNodeTrace> executeNodeAsync(
      String nodeId,
      AgentGraph graph,
      OrchestrationContext staticCtx,
      ConcurrentHashMap<String, String> dynamicEntries,
      AtomicInteger turnCounter,
      AtomicBoolean turnLimitReached,
      AgentGraphRequest request) {

    AgentGraphNode node = graph.node(nodeId);
    String nodeType = node instanceof LeafAgentNode ? "leaf" : "orchestrator";

    request.listener().onNodeStarted(nodeId, nodeType);

    OrchestrationContext injectedCtx = buildInjectedContext(staticCtx, dynamicEntries);

    CompletableFuture<AgentNodeTrace> traceFuture =
        (node instanceof LeafAgentNode leaf)
            ? executeLeafAsync(leaf, injectedCtx, turnCounter, turnLimitReached, request)
            : executeOrchestratorAsync(
                (OrchestratorGraphNode) node, injectedCtx, turnCounter, request);

    return traceFuture.thenApplyAsync(
        trace -> {
          trace.answer().ifPresent(answer -> dynamicEntries.put(nodeId, answer));
          request.listener().onNodeCompleted(trace);
          return trace;
        });
  }

  /**
   * Executes a leaf node using {@link AgentLoop#runAsync}. No thread is blocked during LLM calls;
   * each turn uses {@link AiClient#sendAsync} internally.
   */
  private CompletableFuture<AgentNodeTrace> executeLeafAsync(
      LeafAgentNode node,
      OrchestrationContext injectedCtx,
      AtomicInteger turnCounter,
      AtomicBoolean turnLimitReached,
      AgentGraphRequest request) {

    String effectivePrompt =
        buildEffectivePrompt(node.prompt().orElse(null), request.prompt(), injectedCtx);

    AgentRequest agentRequest =
        AgentRequest.builder()
            .prompt(effectivePrompt)
            .catalog(node.catalog())
            .runner(node.runner())
            .maxTurns(node.maxTurns())
            .model(coalesce(node.model(), request.model()))
            .temperature(coalesce(node.temperature(), request.temperature()))
            .maxTokens(coalesce(node.maxTokens(), request.maxTokens()))
            .build();

    return new AgentLoop(client, retryPolicy)
        .runAsync(agentRequest)
        .thenApplyAsync(
            result -> {
              int newTurns = result.turns().size();
              if (turnCounter.addAndGet(newTurns) >= request.maxTotalAgentTurns()) {
                turnLimitReached.set(true);
              }
              result.turns().forEach(turn -> request.listener().onToolCall(node.id(), turn));
              return (AgentNodeTrace) new LeafNodeTrace(node.id(), result);
            });
  }

  /**
   * Executes an orchestrator node using {@link AgentOrchestrator#runAsync}. No thread is blocked;
   * the orchestrator uses {@link AiClient#sendAsync} for its own turns and {@link
   * AgentLoop#runAsync} for its sub-agents.
   */
  private CompletableFuture<AgentNodeTrace> executeOrchestratorAsync(
      OrchestratorGraphNode node,
      OrchestrationContext injectedCtx,
      AtomicInteger turnCounter,
      AgentGraphRequest request) {

    String effectivePrompt =
        buildEffectivePrompt(node.prompt().orElse(null), request.prompt(), injectedCtx);

    return new AgentOrchestrator(client, retryPolicy)
        .runAsync(
            node.id(),
            node,
            effectivePrompt,
            injectedCtx,
            turnCounter,
            request.maxTotalAgentTurns(),
            request.listener(),
            request.model(),
            request.temperature(),
            request.maxTokens())
        .thenApplyAsync(trace -> (AgentNodeTrace) trace);
  }

  private static boolean anySatisfiedEdge(
      String nodeId,
      List<String> predIds,
      List<AgentNodeTrace> predTraces,
      AgentGraph graph,
      OrchestrationContext staticCtx,
      ConcurrentHashMap<String, String> dynamicEntries) {

    OrchestrationContext evalCtx = buildInjectedContext(staticCtx, dynamicEntries);

    for (int i = 0; i < predIds.size(); i++) {
      String predId = predIds.get(i);
      AgentNodeTrace predTrace = predTraces.get(i);

      Optional<EdgeCondition> condition = graph.edgeCondition(predId, nodeId);

      if (condition.isEmpty()) {
        // Unconditional edge: satisfied unless predecessor was skipped
        if (!(predTrace instanceof SkippedNodeTrace)) return true;
      } else {
        // Conditional edge: satisfied only if predecessor is valid AND condition is true
        if (predTrace.isValid()) {
          EdgeEvaluationContext ctx = new DefaultEdgeEvaluationContext(predTrace, evalCtx);
          try {
            if (condition.get().test(ctx)) return true;
          } catch (Exception ignored) {
            // Condition evaluation error → treat as false
          }
        }
      }
    }
    return false;
  }

  // ── Context helpers ───────────────────────────────────────────────────────────

  private static OrchestrationContext buildInjectedContext(
      OrchestrationContext staticCtx, ConcurrentHashMap<String, String> dynamic) {
    // Start from static entries, overlay all dynamic node results.
    // ConcurrentHashMap's snapshot-on-iteration is consistent enough here because all
    // predecessors are guaranteed complete before this method is called (allOf semantics).
    OrchestrationContext ctx = staticCtx;
    for (Map.Entry<String, String> e : dynamic.entrySet()) {
      ctx = ctx.plus(e.getKey(), e.getValue());
    }
    return ctx;
  }

  private static String buildEffectivePrompt(
      String nodePromptOverride, String globalPrompt, OrchestrationContext ctx) {
    String base =
        (nodePromptOverride != null && !nodePromptOverride.isBlank())
            ? nodePromptOverride
            : globalPrompt;
    return ctx.isEmpty() ? base : ctx.toPromptText() + "\n\n" + base;
  }

  // ── Session memory ────────────────────────────────────────────────────────────

  private static void loadSessionMemory(
      AgentGraphRequest request, ConcurrentHashMap<String, String> dynamic) {
    if (request.sessionId() == null || request.memoryStore() == null) return;
    request
        .memoryStore()
        .load(request.sessionId())
        .ifPresent(summary -> dynamic.put(SessionMemoryStore.SESSION_MEMORY_KEY, summary));
  }

  private static void saveSessionMemory(AgentGraphRequest request, AgentGraphResult result) {
    if (request.sessionId() == null || request.memoryStore() == null) return;
    SessionMemorySummarizer summarizer =
        request.memorySummarizer() != null
            ? request.memorySummarizer()
            : r -> r.answer().orElse("");
    try {
      String summary = summarizer.summarize(result);
      request.memoryStore().save(request.sessionId(), summary != null ? summary : "");
    } catch (Exception ignored) {
      // Memory save failure must never propagate to the caller
    }
  }

  // ── Misc ──────────────────────────────────────────────────────────────────────

  @SuppressWarnings("unchecked")
  private static <T> T coalesce(T first, T second) {
    return first != null ? first : second;
  }

  /** Internal {@link EdgeEvaluationContext} implementation. */
  private static final class DefaultEdgeEvaluationContext implements EdgeEvaluationContext {

    private final AgentNodeTrace sourceTrace;
    private final OrchestrationContext accumulatedContext;

    DefaultEdgeEvaluationContext(AgentNodeTrace sourceTrace, OrchestrationContext ctx) {
      this.sourceTrace = sourceTrace;
      this.accumulatedContext = ctx;
    }

    @Override
    public AgentNodeTrace sourceTrace() {
      return sourceTrace;
    }

    @Override
    public OrchestrationContext accumulatedContext() {
      return accumulatedContext;
    }
  }
}
