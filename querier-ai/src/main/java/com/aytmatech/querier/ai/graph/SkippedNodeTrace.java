package com.aytmatech.querier.ai.graph;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Trace record for a node that did not execute.
 *
 * <p>Reasons include:
 *
 * <ul>
 *   <li>An upstream predecessor failed and {@link AgentGraphRequest#failFast()} is {@code true}.
 *   <li>All incoming conditional edges evaluated to {@code false}.
 *   <li>The global {@link AgentGraphRequest#maxTotalAgentTurns()} limit was reached before this
 *       node could start.
 * </ul>
 *
 * @param nodeId the node's declared ID
 * @param reason human-readable explanation
 */
public record SkippedNodeTrace(String nodeId, String reason) implements AgentNodeTrace {

  /**
   * Compact constructor for null-checks.
   *
   * @param nodeId the node's declared ID
   * @param reason human-readable explanation
   */
  public SkippedNodeTrace {
    Objects.requireNonNull(nodeId, "nodeId must not be null");
    Objects.requireNonNull(reason, "reason must not be null");
  }

  @Override
  public boolean isValid() {
    return false;
  }

  @Override
  public List<String> issues() {
    return List.of("Node '" + nodeId + "' was skipped: " + reason);
  }

  @Override
  public Optional<String> answer() {
    return Optional.empty();
  }
}
