package com.aytmatech.querier.ai.graph;

import com.aytmatech.querier.ai.orchestration.AgentRegistry;
import java.util.Objects;
import java.util.Optional;

/**
 * An {@link AgentGraphNode} that runs a coordinator LLM to dynamically route among sub-agents
 * declared in an {@link AgentRegistry}.
 *
 * <p>The orchestrator LLM never sees the internal {@link
 * com.aytmatech.querier.ai.catalog.QueryCatalog} structure of sub-agents — only their names and
 * descriptions. This maintains the security boundary between domains.
 *
 * <p>An {@code OrchestratorGraphNode} is a first-class graph vertex and may appear anywhere in the
 * topology. Multiple orchestrators may coexist in the same graph, each coordinating their own
 * isolated domain.
 *
 * <p>Example:
 *
 * <pre>{@code
 * OrchestratorGraphNode node = OrchestratorGraphNode.builder()
 *     .id("regional_coordinator")
 *     .description("Coordinates regional sales specialists for multi-region analysis")
 *     .subAgents(AgentRegistry.builder()
 *         .register(AgentDefinition.of("emea_agent", "...", emeaRequest))
 *         .register(AgentDefinition.of("apac_agent", "...", apacRequest))
 *         .build())
 *     .maxOrchestratorTurns(4)
 *     .model("gpt-4o")
 *     .allowParallel(true)
 *     .build();
 * }</pre>
 */
public final class OrchestratorGraphNode implements AgentGraphNode {

  private final String id;
  private final String description;
  private final String prompt;
  private final AgentRegistry subAgents;
  private final int maxOrchestratorTurns;
  private final int maxAgentCalls;
  private final boolean allowParallel;
  private final Double temperature;
  private final String model;
  private final Integer maxTokens;

  private OrchestratorGraphNode(Builder b) {
    this.id = Objects.requireNonNull(b.id, "id must not be null");
    this.description = Objects.requireNonNull(b.description, "description must not be null");
    this.subAgents = Objects.requireNonNull(b.subAgents, "subAgents must not be null");
    this.prompt = b.prompt;
    this.maxOrchestratorTurns = b.maxOrchestratorTurns;
    this.maxAgentCalls = b.maxAgentCalls;
    this.allowParallel = b.allowParallel;
    this.temperature = b.temperature;
    this.model = b.model;
    this.maxTokens = b.maxTokens;
    if (id.isBlank())
      throw new IllegalArgumentException("OrchestratorGraphNode id must not be blank");
    if (description.isBlank())
      throw new IllegalArgumentException("OrchestratorGraphNode description must not be blank");
  }

  @Override
  public String id() {
    return id;
  }

  @Override
  public String description() {
    return description;
  }

  /**
   * Optional node-specific prompt override. When absent, {@link AgentGraphRequest#prompt()} is used
   * as the orchestrator's initial user message.
   *
   * @return the override prompt, or empty
   */
  public Optional<String> prompt() {
    return Optional.ofNullable(prompt);
  }

  /**
   * The registry of specialist sub-agents this orchestrator may invoke.
   *
   * @return the agent registry
   */
  public AgentRegistry subAgents() {
    return subAgents;
  }

  /**
   * Maximum number of orchestrator LLM turns (each one LLM call) in this node's coordination loop.
   * Default: {@code 5}.
   *
   * @return max orchestrator turns
   */
  public int maxOrchestratorTurns() {
    return maxOrchestratorTurns;
  }

  /**
   * Maximum total individual sub-agent invocations this orchestrator may make across all its LLM
   * turns. Default: {@code 10}.
   *
   * @return max agent calls
   */
  public int maxAgentCalls() {
    return maxAgentCalls;
  }

  /**
   * Whether the orchestrator LLM may issue {@code parallel_calls} actions to run multiple
   * sub-agents concurrently. Default: {@code true}.
   *
   * @return whether parallel sub-agent calls are allowed
   */
  public boolean allowParallel() {
    return allowParallel;
  }

  /**
   * Optional sampling temperature for the orchestrator's LLM calls. Fallback chain: node → {@link
   * AgentGraphRequest#temperature()} → endpoint default.
   *
   * @return temperature or {@code null}
   */
  public Double temperature() {
    return temperature;
  }

  /**
   * Optional model override for the orchestrator's LLM calls. Fallback chain: node → {@link
   * AgentGraphRequest#model()} → endpoint default.
   *
   * @return model name or {@code null}
   */
  public String model() {
    return model;
  }

  /**
   * Optional max-tokens for orchestrator LLM calls. Fallback chain: node → {@link
   * AgentGraphRequest#maxTokens()} → endpoint default.
   *
   * @return max tokens or {@code null}
   */
  public Integer maxTokens() {
    return maxTokens;
  }

  /**
   * Convenience factory with default settings.
   *
   * @param id unique node ID
   * @param description human-readable description
   * @param subAgents the registry of sub-agents
   * @return a new orchestrator node with default limits
   */
  public static OrchestratorGraphNode of(String id, String description, AgentRegistry subAgents) {
    return builder().id(id).description(description).subAgents(subAgents).build();
  }

  /**
   * Creates a new {@link Builder}.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  /** Builder for {@link OrchestratorGraphNode}. */
  public static final class Builder {

    private String id;
    private String description;
    private String prompt;
    private AgentRegistry subAgents;
    private int maxOrchestratorTurns = 5;
    private int maxAgentCalls = 10;
    private boolean allowParallel = true;
    private Double temperature;
    private String model;
    private Integer maxTokens;

    private Builder() {}

    /**
     * Sets the unique node ID. Must be non-null and non-blank.
     *
     * @see OrchestratorGraphNode#id()
     * @param id the node ID
     * @return this builder
     */
    public Builder id(String id) {
      this.id = id;
      return this;
    }

    /**
     * Sets the human-readable description. Must be non-null and non-blank.
     *
     * @see OrchestratorGraphNode#description()
     * @param description the description
     * @return this builder
     */
    public Builder description(String description) {
      this.description = description;
      return this;
    }

    /**
     * Sets an optional node-specific prompt override. When absent, {@link
     * AgentGraphRequest#prompt()} is used as the orchestrator's initial user message.
     *
     * @see OrchestratorGraphNode#prompt()
     * @param prompt the prompt override
     * @return this builder
     */
    public Builder prompt(String prompt) {
      this.prompt = prompt;
      return this;
    }

    /**
     * Sets the registry of specialist sub-agents this orchestrator may invoke. Must be non-null.
     *
     * @see OrchestratorGraphNode#subAgents()
     * @param subAgents the agent registry
     * @return this builder
     */
    public Builder subAgents(AgentRegistry subAgents) {
      this.subAgents = subAgents;
      return this;
    }

    /**
     * Sets max orchestrator turns. Must be {@code >= 1}. Default: {@code 5}.
     *
     * @param max the limit
     * @return this builder
     */
    public Builder maxOrchestratorTurns(int max) {
      if (max < 1) throw new IllegalArgumentException("maxOrchestratorTurns must be >= 1");
      this.maxOrchestratorTurns = max;
      return this;
    }

    /**
     * Sets max agent calls. Must be {@code >= 1}. Default: {@code 10}.
     *
     * @param max the limit
     * @return this builder
     */
    public Builder maxAgentCalls(int max) {
      if (max < 1) throw new IllegalArgumentException("maxAgentCalls must be >= 1");
      this.maxAgentCalls = max;
      return this;
    }

    /**
     * Sets whether the orchestrator LLM may issue {@code parallel_calls} actions to run multiple
     * sub-agents concurrently. Default: {@code true}.
     *
     * @see OrchestratorGraphNode#allowParallel()
     * @param allow whether parallel sub-agent calls are allowed
     * @return this builder
     */
    public Builder allowParallel(boolean allow) {
      this.allowParallel = allow;
      return this;
    }

    /**
     * Sets optional sampling temperature for the orchestrator's LLM calls. Fallback chain: node →
     * {@link AgentGraphRequest#temperature()} → endpoint default.
     *
     * @see OrchestratorGraphNode#temperature()
     * @param temperature the temperature value
     * @return this builder
     */
    public Builder temperature(Double temperature) {
      this.temperature = temperature;
      return this;
    }

    /**
     * Sets optional model override for the orchestrator's LLM calls. Fallback chain: node → {@link
     * AgentGraphRequest#model()} → endpoint default.
     *
     * @see OrchestratorGraphNode#model()
     * @param model the model name
     * @return this builder
     */
    public Builder model(String model) {
      this.model = model;
      return this;
    }

    /**
     * Sets optional max-tokens for orchestrator LLM calls. Fallback chain: node → {@link
     * AgentGraphRequest#maxTokens()} → endpoint default.
     *
     * @see OrchestratorGraphNode#maxTokens()
     * @param maxTokens the max tokens value
     * @return this builder
     */
    public Builder maxTokens(Integer maxTokens) {
      this.maxTokens = maxTokens;
      return this;
    }

    /**
     * Builds the node.
     *
     * @return a new {@link OrchestratorGraphNode}
     * @throws NullPointerException if {@code id}, {@code description}, or {@code subAgents} is null
     */
    public OrchestratorGraphNode build() {
      return new OrchestratorGraphNode(this);
    }
  }
}
