package com.aytmatech.querier.ai.orchestration;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Registry of named specialist agents available to an {@link
 * com.aytmatech.querier.ai.graph.OrchestratorGraphNode}.
 *
 * <p>All agent definitions must be pre-declared at build time — the registry is immutable after
 * construction.
 *
 * <p>Example:
 *
 * <pre>{@code
 * AgentRegistry registry = AgentRegistry.builder()
 *     .register(AgentDefinition.of("sales_agent",   "...", salesRequest))
 *     .register(AgentDefinition.of("finance_agent", "...", financeRequest))
 *     .build();
 * }</pre>
 */
public final class AgentRegistry {

  private final Map<String, AgentDefinition> agents;

  private AgentRegistry(Builder b) {
    this.agents = Collections.unmodifiableMap(new LinkedHashMap<>(b.agents));
  }

  /**
   * Resolves an agent by name.
   *
   * @param name the agent name as declared in {@link AgentDefinition#name()}
   * @return the definition, or empty if no agent with that name is registered
   */
  public Optional<AgentDefinition> resolve(String name) {
    return Optional.ofNullable(agents.get(name));
  }

  /**
   * Returns all registered agent definitions in registration order. Used by the orchestrator LLM
   * prompt to describe available agents.
   *
   * @return unmodifiable insertion-ordered list of definitions
   */
  public List<AgentDefinition> definitions() {
    return new ArrayList<>(agents.values());
  }

  /**
   * Returns whether this registry contains no agents.
   *
   * @return {@code true} if empty
   */
  public boolean isEmpty() {
    return agents.isEmpty();
  }

  /**
   * Returns the number of registered agents.
   *
   * @return agent count
   */
  public int size() {
    return agents.size();
  }

  /**
   * Creates a new {@link Builder}.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  /** Builder for {@link AgentRegistry}. */
  public static final class Builder {

    private final Map<String, AgentDefinition> agents = new LinkedHashMap<>();

    private Builder() {}

    /**
     * Registers an agent definition. If a definition with the same name already exists, the new
     * registration replaces it.
     *
     * @param definition the agent definition to register
     * @return this builder
     */
    public Builder register(AgentDefinition definition) {
      Objects.requireNonNull(definition, "definition must not be null");
      agents.put(definition.name(), definition);
      return this;
    }

    /**
     * Builds the registry.
     *
     * @return a new {@link AgentRegistry}
     * @throws IllegalStateException if no agents have been registered
     */
    public AgentRegistry build() {
      if (agents.isEmpty()) {
        throw new IllegalStateException("AgentRegistry requires at least one registered agent");
      }
      return new AgentRegistry(this);
    }
  }
}
