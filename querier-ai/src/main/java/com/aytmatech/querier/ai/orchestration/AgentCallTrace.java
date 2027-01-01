package com.aytmatech.querier.ai.orchestration;

import com.aytmatech.querier.ai.agent.AgentResult;
import java.util.Objects;
import java.util.Optional;

/**
 * An immutable record of one agent invocation made by an orchestrator node during its conversation
 * loop.
 *
 * <p>Contained in {@link com.aytmatech.querier.ai.graph.OrchestratorNodeTrace#agentCalls()},
 * providing the full sub-agent execution trace for audit and debugging.
 *
 * @param agentName the name of the agent invoked, matching its {@link AgentDefinition#name()}
 * @param prompt the effective prompt sent to the agent (may include context prefix)
 * @param result the full sub-agent result, including every {@link
 *     com.aytmatech.querier.ai.agent.AgentTurn}
 * @param parallel {@code true} when this call was part of a parallel fan-out within the
 *     orchestrator
 * @param callIndex 0-based index of this call across all agent calls within the orchestrator node
 */
public record AgentCallTrace(
    String agentName, String prompt, AgentResult result, boolean parallel, int callIndex) {

  /**
   * Compact constructor for null and range checks.
   *
   * @param agentName the name of the agent invoked, matching its {@link AgentDefinition#name()}
   * @param prompt the effective prompt sent to the agent (may include context prefix)
   * @param result the full sub-agent result, including every {@link
   *     com.aytmatech.querier.ai.agent.AgentTurn}
   * @param parallel {@code true} when this call was part of a parallel fan-out within the
   *     orchestrator
   * @param callIndex 0-based index of this call across all agent calls within the orchestrator node
   */
  public AgentCallTrace {
    Objects.requireNonNull(agentName, "agentName must not be null");
    Objects.requireNonNull(prompt, "prompt must not be null");
    Objects.requireNonNull(result, "result must not be null");
    if (callIndex < 0) throw new IllegalArgumentException("callIndex must be >= 0");
  }

  /**
   * Convenience shortcut for {@code result.answer()}.
   *
   * @return the sub-agent's answer or empty
   */
  public Optional<String> answer() {
    return result.answer();
  }

  /**
   * Convenience shortcut for {@code result.isValid()}.
   *
   * @return whether the sub-agent execution succeeded
   */
  public boolean isValid() {
    return result.isValid();
  }
}
