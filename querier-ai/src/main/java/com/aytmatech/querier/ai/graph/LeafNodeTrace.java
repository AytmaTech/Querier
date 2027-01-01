package com.aytmatech.querier.ai.graph;

import com.aytmatech.querier.ai.agent.AgentResult;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Trace record for a {@link LeafAgentNode} execution. Contains the full {@link AgentResult} of the
 * underlying {@link com.aytmatech.querier.ai.agent.AgentLoop}, including every {@link
 * com.aytmatech.querier.ai.agent.AgentTurn} (tool name, arguments, {@link
 * com.aytmatech.querier.Select} built, rows returned) for complete audit capability.
 *
 * @param nodeId the node's declared ID
 * @param agentResult the full result of the AgentLoop execution
 */
public record LeafNodeTrace(String nodeId, AgentResult agentResult) implements AgentNodeTrace {

  /**
   * Compact constructor for null-checks.
   *
   * @param nodeId the node's declared ID
   * @param agentResult the full result of the AgentLoop execution
   */
  public LeafNodeTrace {
    Objects.requireNonNull(nodeId, "nodeId must not be null");
    Objects.requireNonNull(agentResult, "agentResult must not be null");
  }

  @Override
  public boolean isValid() {
    return agentResult.isValid();
  }

  @Override
  public List<String> issues() {
    return agentResult.issues();
  }

  @Override
  public Optional<String> answer() {
    return agentResult.answer();
  }
}
