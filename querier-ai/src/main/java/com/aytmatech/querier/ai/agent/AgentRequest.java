package com.aytmatech.querier.ai.agent;

import com.aytmatech.querier.QueryRunner;
import com.aytmatech.querier.ai.catalog.QueryCatalog;
import java.util.Objects;

/**
 * Input to the multi-turn Query-Dispatch agent.
 *
 * <p>The agent calls {@link com.aytmatech.querier.ai.catalog.QuerierTool}-annotated tools in
 * sequence, feeding each result back to the LLM, until the LLM synthesises a final answer or {@link
 * #maxTurns()} is reached.
 *
 * <p>Example:
 *
 * <pre>{@code
 * AgentRequest request = AgentRequest.builder()
 *     .prompt("Who are our top 5 customers and what were their last 3 orders?")
 *     .catalog(catalog)
 *     .runner(select -> jdbcTemplate.queryForList(select.toSql(), select.params()))
 *     .maxTurns(8)
 *     .build();
 * }</pre>
 */
public final class AgentRequest {

  private static final int DEFAULT_MAX_TURNS = 10;

  private final String prompt;
  private final QueryCatalog catalog;
  private final QueryRunner runner;
  private final int maxTurns;
  private final Double temperature;
  private final String model;
  private final Integer maxTokens;

  private AgentRequest(Builder b) {
    this.prompt = Objects.requireNonNull(b.prompt, "prompt must not be null");
    this.catalog = Objects.requireNonNull(b.catalog, "catalog must not be null");
    this.runner = Objects.requireNonNull(b.runner, "runner must not be null");
    this.maxTurns = b.maxTurns;
    this.temperature = b.temperature;
    this.model = b.model;
    this.maxTokens = b.maxTokens;
  }

  /**
   * The natural-language question the agent should answer.
   *
   * @return the prompt
   */
  public String prompt() {
    return prompt;
  }

  /**
   * The catalog of tools the agent may invoke.
   *
   * @return the query catalog
   */
  public QueryCatalog catalog() {
    return catalog;
  }

  /**
   * The {@link QueryRunner} used to execute each tool's {@link com.aytmatech.querier.Select} and
   * return rows to the LLM.
   *
   * @return the query runner
   */
  public QueryRunner runner() {
    return runner;
  }

  /**
   * Maximum number of tool-call turns before the agent aborts. Prevents unbounded LLM loops.
   * Defaults to {@value #DEFAULT_MAX_TURNS}.
   *
   * @return the turn limit
   */
  public int maxTurns() {
    return maxTurns;
  }

  /**
   * Optional sampling temperature override.
   *
   * @return temperature or {@code null}
   */
  public Double temperature() {
    return temperature;
  }

  /**
   * Optional model name override.
   *
   * @return model name or {@code null}
   */
  public String model() {
    return model;
  }

  /**
   * Optional max-tokens override per turn.
   *
   * @return max tokens or {@code null}
   */
  public Integer maxTokens() {
    return maxTokens;
  }

  /**
   * Creates a new {@link Builder}.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  /** Builder for {@link AgentRequest}. */
  public static final class Builder {

    private String prompt;
    private QueryCatalog catalog;
    private QueryRunner runner;
    private int maxTurns = DEFAULT_MAX_TURNS;
    private Double temperature;
    private String model;
    private Integer maxTokens;

    private Builder() {}

    /**
     * Sets the natural-language question.
     *
     * @param prompt the user's question
     * @return this builder
     */
    public Builder prompt(String prompt) {
      this.prompt = prompt;
      return this;
    }

    /**
     * Sets the tool catalog.
     *
     * @param catalog the query catalog
     * @return this builder
     */
    public Builder catalog(QueryCatalog catalog) {
      this.catalog = catalog;
      return this;
    }

    /**
     * Sets the {@link QueryRunner} that executes tool queries and returns rows.
     *
     * @param runner the query runner
     * @return this builder
     */
    public Builder runner(QueryRunner runner) {
      this.runner = runner;
      return this;
    }

    /**
     * Sets the maximum number of tool-call turns.
     *
     * @param maxTurns must be &ge; 1
     * @return this builder
     * @throws IllegalArgumentException if {@code maxTurns < 1}
     */
    public Builder maxTurns(int maxTurns) {
      if (maxTurns < 1)
        throw new IllegalArgumentException("maxTurns must be >= 1, got: " + maxTurns);
      this.maxTurns = maxTurns;
      return this;
    }

    /**
     * Sets the sampling temperature.
     *
     * @param temperature sampling temperature; {@code null} uses the endpoint default
     * @return this builder
     */
    public Builder temperature(Double temperature) {
      this.temperature = temperature;
      return this;
    }

    /**
     * Sets the model name override.
     *
     * @param model model name; {@code null} uses the endpoint default
     * @return this builder
     */
    public Builder model(String model) {
      this.model = model;
      return this;
    }

    /**
     * Sets the max-tokens limit per turn.
     *
     * @param maxTokens max output tokens; {@code null} uses the endpoint default
     * @return this builder
     */
    public Builder maxTokens(Integer maxTokens) {
      this.maxTokens = maxTokens;
      return this;
    }

    /**
     * Builds the {@link AgentRequest}.
     *
     * @return a new request
     */
    public AgentRequest build() {
      return new AgentRequest(this);
    }
  }
}
