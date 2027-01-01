package com.aytmatech.querier.ai.dispatch;

import com.aytmatech.querier.ai.catalog.QueryCatalog;
import java.util.Objects;

/**
 * Input to the Query-Dispatch feature.
 *
 * <p>Contains the natural-language prompt and the {@link QueryCatalog} of developer-defined tools
 * the LLM may select from. No schema context or entity classes are required — the catalog IS the
 * security boundary.
 *
 * <p>Example:
 *
 * <pre>{@code
 * DispatchRequest request = DispatchRequest.builder()
 *     .prompt("Top 10 customers by revenue last month")
 *     .catalog(catalog)
 *     .build();
 * }</pre>
 */
public final class DispatchRequest {

  private final String prompt;
  private final QueryCatalog catalog;
  private final Double temperature;
  private final String model;
  private final Integer maxTokens;

  private DispatchRequest(Builder b) {
    this.prompt = Objects.requireNonNull(b.prompt, "prompt must not be null");
    this.catalog = Objects.requireNonNull(b.catalog, "catalog must not be null");
    this.temperature = b.temperature;
    this.model = b.model;
    this.maxTokens = b.maxTokens;
  }

  /**
   * The natural-language description of the desired query.
   *
   * @return the prompt
   */
  public String prompt() {
    return prompt;
  }

  /**
   * The {@link QueryCatalog} of developer-defined tools the LLM may select from.
   *
   * @return the catalog
   */
  public QueryCatalog catalog() {
    return catalog;
  }

  /**
   * Optional sampling temperature override. When {@code null} the endpoint default is used.
   *
   * @return temperature or {@code null}
   */
  public Double temperature() {
    return temperature;
  }

  /**
   * Optional model name override. When {@code null} the endpoint default is used.
   *
   * @return model name or {@code null}
   */
  public String model() {
    return model;
  }

  /**
   * Optional max-tokens override. When {@code null} the endpoint default is used.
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

  /** Builder for {@link DispatchRequest}. */
  public static final class Builder {

    private String prompt;
    private QueryCatalog catalog;
    private Double temperature;
    private String model;
    private Integer maxTokens;

    private Builder() {}

    /**
     * Sets the natural-language prompt.
     *
     * @param prompt the user's question or instruction
     * @return this builder
     */
    public Builder prompt(String prompt) {
      this.prompt = prompt;
      return this;
    }

    /**
     * Sets the {@link QueryCatalog} of tools the LLM may choose from.
     *
     * @param catalog the query catalog
     * @return this builder
     */
    public Builder catalog(QueryCatalog catalog) {
      this.catalog = catalog;
      return this;
    }

    /**
     * Sets the sampling temperature for this request.
     *
     * @param temperature sampling temperature; {@code null} uses the endpoint default
     * @return this builder
     */
    public Builder temperature(Double temperature) {
      this.temperature = temperature;
      return this;
    }

    /**
     * Sets the model name for this request.
     *
     * @param model model name; {@code null} uses the endpoint default
     * @return this builder
     */
    public Builder model(String model) {
      this.model = model;
      return this;
    }

    /**
     * Sets the max-tokens limit for this request.
     *
     * @param maxTokens max output tokens; {@code null} uses the endpoint default
     * @return this builder
     */
    public Builder maxTokens(Integer maxTokens) {
      this.maxTokens = maxTokens;
      return this;
    }

    /**
     * Builds the {@link DispatchRequest}.
     *
     * @return a new request
     * @throws NullPointerException if {@code prompt} or {@code catalog} is null
     */
    public DispatchRequest build() {
      return new DispatchRequest(this);
    }
  }
}
