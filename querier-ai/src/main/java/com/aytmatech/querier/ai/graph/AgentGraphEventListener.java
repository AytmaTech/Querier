package com.aytmatech.querier.ai.graph;

import com.aytmatech.querier.ai.agent.AgentTurn;
import com.aytmatech.querier.ai.orchestration.AgentCallTrace;

/**
 * Listener for progressive events during graph execution. All methods have default no-op
 * implementations; implement only what you need.
 *
 * <p><strong>Thread safety:</strong> All callbacks are invoked synchronously on the graph executor
 * thread. For parallel branches, callbacks may arrive concurrently from different threads.
 * Implementations <em>must be thread-safe and non-blocking</em> — a slow listener delays the entire
 * graph execution.
 *
 * <p>Spring SSE integration example:
 *
 * <pre>{@code
 * public class SseAgentListener implements AgentGraphEventListener {
 *     private final SseEmitter emitter;
 *
 *     @Override public void onNodeStarted(String nodeId, String nodeType) {
 *         emitter.send(SseEmitter.event().name("started").data(nodeId));
 *     }
 *     @Override public void onNodeCompleted(AgentNodeTrace trace) {
 *         emitter.send(SseEmitter.event().name("completed")
 *             .data(trace.nodeId() + ":" + trace.isValid()));
 *     }
 *     @Override public void onGraphCompleted(AgentGraphResult result) {
 *         emitter.send(SseEmitter.event().name("answer").data(result.answer().orElse("")));
 *         emitter.complete();
 *     }
 * }
 * }</pre>
 */
public interface AgentGraphEventListener {

  /**
   * Called when a node is submitted for execution. May be called concurrently for parallel nodes.
   *
   * @param nodeId the node's declared ID
   * @param nodeType {@code "leaf"} or {@code "orchestrator"}
   */
  default void onNodeStarted(String nodeId, String nodeType) {}

  /**
   * Called when a node finishes (success, failure, or skip). Always called if {@link
   * #onNodeStarted} was called for the same node.
   *
   * @param trace the completed node trace
   */
  default void onNodeCompleted(AgentNodeTrace trace) {}

  /**
   * Called after each tool call within a leaf agent (each {@link AgentTurn}). Provides real-time
   * visibility into what data is being retrieved.
   *
   * @param nodeId the leaf node executing the turn
   * @param turn the completed tool call
   */
  default void onToolCall(String nodeId, AgentTurn turn) {}

  /**
   * Called when an orchestrator node invokes one of its sub-agents.
   *
   * @param nodeId the orchestrator node's ID
   * @param call the sub-agent invocation record
   */
  default void onOrchestratorAgentCall(String nodeId, AgentCallTrace call) {}

  /**
   * Called when the entire graph execution finishes, whether successfully or not.
   *
   * @param result the final graph result
   */
  default void onGraphCompleted(AgentGraphResult result) {}

  /**
   * Called when a graph-level error occurs that is not tied to a specific node.
   *
   * @param message the error message
   */
  default void onGraphError(String message) {}
}
