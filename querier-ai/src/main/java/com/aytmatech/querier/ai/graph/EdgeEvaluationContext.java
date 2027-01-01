package com.aytmatech.querier.ai.graph;

import com.aytmatech.querier.ai.orchestration.OrchestrationContext;
import java.util.Optional;

/**
 * Runtime context provided to an {@link EdgeCondition} when it is evaluated after the source node
 * completes.
 */
public interface EdgeEvaluationContext {

  /**
   * The full execution trace of the source node that just completed. Use this to inspect the
   * agent's answer, its validity, and the tool calls it made.
   *
   * @return the source node's trace
   */
  AgentNodeTrace sourceTrace();

  /**
   * The accumulated execution context at the time of evaluation. Contains the developer-supplied
   * initial context plus answers from all nodes that completed before the source node. The source
   * node's own answer is accessible under its node ID.
   *
   * @return the accumulated context snapshot
   */
  OrchestrationContext accumulatedContext();

  /**
   * Convenience shortcut for {@code sourceTrace().answer()}.
   *
   * @return the source node's answer, or empty
   */
  default Optional<String> sourceAnswer() {
    return sourceTrace().answer();
  }

  /**
   * Convenience shortcut for {@code sourceTrace().isValid()}.
   *
   * @return whether the source node completed successfully
   */
  default boolean sourceIsValid() {
    return sourceTrace().isValid();
  }
}
