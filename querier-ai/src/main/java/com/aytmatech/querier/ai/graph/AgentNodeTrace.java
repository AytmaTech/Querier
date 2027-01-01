package com.aytmatech.querier.ai.graph;

import java.util.List;
import java.util.Optional;

/**
 * Immutable record of one node's execution within a multi-agent graph run.
 *
 * <p>The sealed type hierarchy mirrors the graph node types exactly, enabling full Java pattern
 * matching over the trace structure:
 *
 * <pre>{@code
 * void printTrace(AgentNodeTrace trace, String indent) {
 *     switch (trace) {
 *         case LeafNodeTrace t ->
 *             System.out.printf("%s[leaf] %s: %s%n", indent, t.nodeId(),
 *                 t.isValid() ? t.answer().orElse("?") : "FAILED");
 *         case OrchestratorNodeTrace t ->
 *             System.out.printf("%s[orch] %s: %d calls%n",
 *                 indent, t.nodeId(), t.agentCalls().size());
 *         case SkippedNodeTrace t ->
 *             System.out.printf("%s[skip] %s — %s%n", indent, t.nodeId(), t.reason());
 *     }
 * }
 * }</pre>
 */
public sealed interface AgentNodeTrace
    permits LeafNodeTrace, OrchestratorNodeTrace, SkippedNodeTrace {

  /**
   * The node's declared ID, matching the value passed to {@link
   * AgentGraph.Builder#node(AgentGraphNode)}.
   *
   * @return node ID
   */
  String nodeId();

  /**
   * Whether this node completed successfully and produced an answer.
   *
   * @return {@code true} on success
   */
  boolean isValid();

  /**
   * Structured issues describing what went wrong. Empty when {@link #isValid()} is {@code true}.
   *
   * @return unmodifiable list of issue messages
   */
  List<String> issues();

  /**
   * The answer produced by this node. Present only when {@link #isValid()} is {@code true}.
   *
   * @return the answer or empty
   */
  Optional<String> answer();
}
