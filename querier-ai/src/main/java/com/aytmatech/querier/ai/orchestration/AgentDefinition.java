package com.aytmatech.querier.ai.orchestration;

import com.aytmatech.querier.ai.agent.AgentRequest;
import java.util.Objects;

/**
 * Declares a specialist agent that an {@link com.aytmatech.querier.ai.graph.OrchestratorGraphNode}
 * may invoke.
 *
 * <p>The {@link #description()} is the only information the orchestrator LLM sees about this agent
 * — the underlying {@link com.aytmatech.querier.ai.catalog.QueryCatalog} structure is never
 * exposed. Write descriptions clearly, stating the domain, the kind of questions the agent handles,
 * and any important constraints.
 *
 * <p>The {@link #agentRequest()} is a configuration template. The orchestrator overrides the prompt
 * at invocation time with its own focused sub-question.
 *
 * <p>Example:
 *
 * <pre>{@code
 * AgentDefinition.of(
 *     "sales_agent",
 *     "Sales domain: revenue analysis, top customers, order trends, regional performance. " +
 *     "Use for any question requiring data from the orders or customers domain.",
 *     AgentRequest.builder()
 *         .prompt("placeholder")   // overridden at invocation time
 *         .catalog(salesCatalog)
 *         .runner(runner)
 *         .maxTurns(6)
 *         .model("gpt-4o-mini")
 *         .build())
 * }</pre>
 */
public record AgentDefinition(String name, String description, AgentRequest agentRequest) {

  /**
   * Compact constructor for null and blank checks.
   *
   * @param name unique agent name within a registry; recommended pattern: [a-zA-Z0-9_-]+
   * @param description LLM-facing description used to decide when to invoke this agent
   * @param agentRequest configuration template; prompt is overridden at invocation time
   */
  public AgentDefinition {
    Objects.requireNonNull(name, "name must not be null");
    Objects.requireNonNull(description, "description must not be null");
    Objects.requireNonNull(agentRequest, "agentRequest must not be null");
    if (name.isBlank())
      throw new IllegalArgumentException("AgentDefinition name must not be blank");
    if (description.isBlank())
      throw new IllegalArgumentException("AgentDefinition description must not be blank");
  }

  /**
   * Convenience factory.
   *
   * @param name unique agent name within a registry; recommended pattern: [a-zA-Z0-9_-]+
   * @param description LLM-facing description used to decide when to invoke this agent
   * @param agentRequest configuration template; prompt is overridden at invocation time
   * @return a new {@link AgentDefinition}
   */
  public static AgentDefinition of(String name, String description, AgentRequest agentRequest) {
    return new AgentDefinition(name, description, agentRequest);
  }
}
