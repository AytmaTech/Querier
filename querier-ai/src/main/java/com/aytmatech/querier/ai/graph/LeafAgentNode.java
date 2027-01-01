package com.aytmatech.querier.ai.graph;

import com.aytmatech.querier.QueryRunner;
import com.aytmatech.querier.ai.catalog.QueryCatalog;
import java.util.Objects;
import java.util.Optional;

/**
 * An {@link AgentGraphNode} that runs a single {@link com.aytmatech.querier.ai.agent.AgentLoop},
 * retrieving data through developer-defined {@link
 * com.aytmatech.querier.ai.catalog.QuerierTool}-annotated methods.
 *
 * <p>When {@link #prompt()} is absent the graph's global {@link AgentGraphRequest#prompt()} is used
 * as this node's prompt. When present, it overrides the global prompt for this specific node —
 * useful in sequential chains where each step has a different focused task.
 *
 * <p>Example:
 *
 * <pre>{@code
 * LeafAgentNode node = LeafAgentNode.builder()
 *     .id("sales_analysis")
 *     .description("Analyses Q4 sales performance metrics")
 *     .prompt("Retrieve top 10 products by revenue in Q4 2024")  // optional
 *     .catalog(salesCatalog)
 *     .runner(runner)
 *     .maxTurns(5)
 *     .model("gpt-4o-mini")
 *     .build();
 * }</pre>
 */
public final class LeafAgentNode implements AgentGraphNode {

  private final String id;
  private final String description;
  private final String prompt;
  private final QueryCatalog catalog;
  private final QueryRunner runner;
  private final int maxTurns;
  private final Double temperature;
  private final String model;
  private final Integer maxTokens;

  private LeafAgentNode(Builder b) {
    this.id = Objects.requireNonNull(b.id, "id must not be null");
    this.description = Objects.requireNonNull(b.description, "description must not be null");
    this.catalog = Objects.requireNonNull(b.catalog, "catalog must not be null");
    this.runner = Objects.requireNonNull(b.runner, "runner must not be null");
    this.prompt = b.prompt;
    this.maxTurns = b.maxTurns;
    this.temperature = b.temperature;
    this.model = b.model;
    this.maxTokens = b.maxTokens;
    if (id.isBlank()) throw new IllegalArgumentException("LeafAgentNode id must not be blank");
    if (description.isBlank())
      throw new IllegalArgumentException("LeafAgentNode description must not be blank");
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
   * Optional node-specific prompt. When present, overrides {@link AgentGraphRequest#prompt()} for
   * this node. The accumulated execution context is prepended regardless.
   *
   * @return the override prompt, or empty to use the global graph prompt
   */
  public Optional<String> prompt() {
    return Optional.ofNullable(prompt);
  }

  /**
   * The {@link QueryCatalog} of developer-defined tools this node's agent may invoke.
   *
   * @return the query catalog
   */
  public QueryCatalog catalog() {
    return catalog;
  }

  /**
   * The {@link QueryRunner} that executes {@link com.aytmatech.querier.Select} queries and returns
   * rows to the agent.
   *
   * @return the query runner
   */
  public QueryRunner runner() {
    return runner;
  }

  /**
   * Maximum number of agent loop turns (each one LLM call) this node may make. Must be {@code >=
   * 1}. Default: {@code 10}.
   *
   * @return max turns
   */
  public int maxTurns() {
    return maxTurns;
  }

  /**
   * Optional sampling temperature override. When {@code null}, the {@link
   * AgentGraphRequest#temperature()} fallback is used, then the endpoint default.
   *
   * @return temperature or {@code null}
   */
  public Double temperature() {
    return temperature;
  }

  /**
   * Optional model override. When {@code null}, the {@link AgentGraphRequest#model()} fallback is
   * used, then the endpoint default.
   *
   * @return model name or {@code null}
   */
  public String model() {
    return model;
  }

  /**
   * Optional max-tokens override. When {@code null}, the {@link AgentGraphRequest#maxTokens()}
   * fallback is used, then the endpoint default.
   *
   * @return max tokens or {@code null}
   */
  public Integer maxTokens() {
    return maxTokens;
  }

  /**
   * Convenience factory for the most common case: no per-node prompt override, default turns.
   *
   * @param id unique node ID
   * @param description human-readable description
   * @param catalog the query catalog
   * @param runner the query runner
   * @return a new leaf node with default settings
   */
  public static LeafAgentNode of(
      String id, String description, QueryCatalog catalog, QueryRunner runner) {
    return builder().id(id).description(description).catalog(catalog).runner(runner).build();
  }

  /**
   * Creates a new {@link Builder}.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  /** Builder for {@link LeafAgentNode}. */
  public static final class Builder {

    private String id;
    private String description;
    private String prompt;
    private QueryCatalog catalog;
    private QueryRunner runner;
    private int maxTurns = 10;
    private Double temperature;
    private String model;
    private Integer maxTokens;

    private Builder() {}

    /**
     * Sets the node ID. Must be unique within the graph.
     *
     * @see LeafAgentNode#id()
     * @param id unique node ID
     * @return this builder
     */
    public Builder id(String id) {
      this.id = id;
      return this;
    }

    /**
     * Sets the node description. Should be human-readable and concise.
     *
     * @see LeafAgentNode#description()
     * @param description human-readable description
     * @return this builder
     */
    public Builder description(String description) {
      this.description = description;
      return this;
    }

    /**
     * Sets an optional node-specific prompt. When present, overrides {@link
     * AgentGraphRequest#prompt()} for this node. The accumulated execution context is prepended
     * regardless.
     *
     * @see LeafAgentNode#prompt()
     * @param prompt the override prompt, or null to use the global graph prompt
     * @return this builder
     */
    public Builder prompt(String prompt) {
      this.prompt = prompt;
      return this;
    }

    /**
     * Sets the query catalog of developer-defined tools this node's agent may invoke.
     *
     * @see LeafAgentNode#catalog()
     * @param catalog the query catalog
     * @return this builder
     */
    public Builder catalog(QueryCatalog catalog) {
      this.catalog = catalog;
      return this;
    }

    /**
     * Sets the query runner that executes {@link com.aytmatech.querier.Select} queries and returns
     * rows to the agent.
     *
     * @see LeafAgentNode#runner()
     * @param runner the query runner
     * @return this builder
     */
    public Builder runner(QueryRunner runner) {
      this.runner = runner;
      return this;
    }

    /**
     * Sets max turns. Must be {@code >= 1}. Default: {@code 10}.
     *
     * @param maxTurns the turn limit
     * @return this builder
     */
    public Builder maxTurns(int maxTurns) {
      if (maxTurns < 1) throw new IllegalArgumentException("maxTurns must be >= 1");
      this.maxTurns = maxTurns;
      return this;
    }

    /**
     * Sets an optional sampling temperature override. When {@code null}, the {@link
     * AgentGraphRequest#temperature()} fallback is used, then the endpoint default.
     *
     * @see LeafAgentNode#temperature()
     * @param temperature the temperature override, or null to use the fallback
     * @return this builder
     */
    public Builder temperature(Double temperature) {
      this.temperature = temperature;
      return this;
    }

    /**
     * Sets an optional model override. When {@code null}, the {@link AgentGraphRequest#model()}
     * fallback is used, then the endpoint default.
     *
     * @see LeafAgentNode#model()
     * @param model the model override, or null to use the fallback
     * @return this builder
     */
    public Builder model(String model) {
      this.model = model;
      return this;
    }

    /**
     * Sets an optional max-tokens override. When {@code null}, the {@link
     * AgentGraphRequest#maxTokens()} fallback is used, then the endpoint default.
     *
     * @see LeafAgentNode#maxTokens()
     * @param maxTokens the max-tokens override, or null to use the fallback
     * @return this builder
     */
    public Builder maxTokens(Integer maxTokens) {
      this.maxTokens = maxTokens;
      return this;
    }

    /**
     * Builds the node.
     *
     * @return a new {@link LeafAgentNode}
     * @throws NullPointerException if {@code id}, {@code description}, {@code catalog}, or {@code
     *     runner} is null
     */
    public LeafAgentNode build() {
      return new LeafAgentNode(this);
    }
  }
}
