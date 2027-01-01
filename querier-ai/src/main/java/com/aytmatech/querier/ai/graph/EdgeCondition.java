package com.aytmatech.querier.ai.graph;

/**
 * Determines at runtime whether a directed edge should be traversed after the source node
 * completes. Evaluated immediately after the source node finishes, before the target node is
 * submitted for execution.
 *
 * <p>An unconditional edge (declared via {@link AgentGraph.Builder#edge(String, String)}) is always
 * traversed. A conditional edge (declared via {@link AgentGraph.Builder#conditionalEdge(String,
 * String, EdgeCondition)}) is traversed only when this function returns {@code true}.
 *
 * <p>If no incoming conditional edge evaluates to true for a target node, the target is recorded as
 * {@link SkippedNodeTrace} with the reason {@code "no applicable conditional edge was satisfied"}.
 *
 * <p>Example — route to risk path only when the analysis finds risk signals:
 *
 * <pre>{@code
 * .conditionalEdge("analysis", "risk_assessment",
 *     ctx -> ctx.sourceAnswer().orElse("").toUpperCase().contains("HIGH RISK"))
 * }</pre>
 *
 * <p><strong>Thread safety:</strong> Condition implementations must be stateless or thread-safe —
 * they may be evaluated concurrently when parallel nodes complete simultaneously.
 */
@FunctionalInterface
public interface EdgeCondition {

  /**
   * Tests whether this edge should be traversed.
   *
   * @param context the runtime context provided at evaluation time
   * @return {@code true} to traverse the edge and start the target node; {@code false} to skip it
   */
  boolean test(EdgeEvaluationContext context);
}
