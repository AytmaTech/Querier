package com.aytmatech.querier.ai.graph;

import com.aytmatech.querier.ai.orchestration.AgentCallTrace;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Trace record for an {@link OrchestratorGraphNode} execution. Contains the ordered list of every
 * sub-agent invocation made by the orchestrator LLM during its coordination loop, plus the
 * orchestrator's final synthesised answer.
 *
 * @param nodeId the orchestrator node's declared ID
 * @param agentCalls ordered record of every sub-agent invocation; each includes the full {@link
 *     com.aytmatech.querier.ai.agent.AgentResult} of that sub-agent
 * @param answer the orchestrator's final synthesised answer; {@code null} if the orchestrator
 *     failed to produce an answer
 */
public record OrchestratorNodeTrace(
    String nodeId, List<AgentCallTrace> agentCalls, Optional<String> answer)
    implements AgentNodeTrace {

  /**
   * Compact constructor for null-checks and defensive copy.
   *
   * @param nodeId the orchestrator node's declared ID
   * @param agentCalls ordered record of every sub-agent invocation; each includes the full {@link
   *     com.aytmatech.querier.ai.agent.AgentResult} of that sub-agent
   * @param answer the orchestrator's final synthesised answer; {@code null} if the orchestrator
   *     failed to produce an answer
   */
  public OrchestratorNodeTrace {
    Objects.requireNonNull(nodeId, "nodeId must not be null");
    agentCalls = agentCalls != null ? List.copyOf(agentCalls) : List.of();
  }

  @Override
  public boolean isValid() {
    return answer.isPresent();
  }

  @Override
  public List<String> issues() {
    if (answer.isPresent()) return List.of();
    return List.of("Orchestrator node '" + nodeId + "' failed to produce a final answer");
  }

  @Override
  public Optional<String> answer() {
    return answer;
  }
}
