package com.aytmatech.querier.ai.dispatch;

import com.aytmatech.querier.ai.catalog.QueryCatalog;
import java.util.Objects;

/**
 * Input to the dashboard Query-Dispatch feature.
 *
 * <p>The {@link QueryCatalog} contains the widget query tools the LLM may select from. No SQL is
 * generated — the LLM picks tools, supplies arguments, and proposes chart metadata. All query logic
 * is defined by the developer's {@link com.aytmatech.querier.ai.catalog.QuerierTool}-annotated
 * methods.
 *
 * <p>Example:
 *
 * <pre>{@code
 * DashboardDispatchRequest request = DashboardDispatchRequest.builder()
 *     .prompt("Sales overview: revenue by month and top products")
 *     .catalog(dashboardCatalog)
 *     .build();
 * }</pre>
 */
public final class DashboardDispatchRequest {

  private final String prompt;
  private final QueryCatalog catalog;
  private final Double temperature;
  private final String model;
  private final Integer maxTokens;

  private DashboardDispatchRequest(Builder b) {
    this.prompt = Objects.requireNonNull(b.prompt, "prompt must not be null");
    this.catalog = Objects.requireNonNull(b.catalog, "catalog must not be null");
    this.temperature = b.temperature;
    this.model = b.model;
    this.maxTokens = b.maxTokens;
  }

  /**
   * The natural-language dashboard description.
   *
   * @return the prompt
   */
  public String prompt() {
    return prompt;
  }

  /**
   * The catalog of widget query tools the LLM may select from.
   *
   * @return the catalog
   */
  public QueryCatalog catalog() {
    return catalog;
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
   * Optional max-tokens override.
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

  /** Builder for {@link DashboardDispatchRequest}. */
  public static final class Builder {

    private String prompt;
    private QueryCatalog catalog;
    private Double temperature;
    private String model;
    private Integer maxTokens;

    private Builder() {}

    /**
     * Sets the natural-language dashboard description.
     *
     * @param prompt the dashboard description
     * @return this builder
     */
    public Builder prompt(String prompt) {
      this.prompt = prompt;
      return this;
    }

    /**
     * Sets the catalog of widget query tools.
     *
     * @param catalog the query catalog
     * @return this builder
     */
    public Builder catalog(QueryCatalog catalog) {
      this.catalog = catalog;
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
     * Sets the max-tokens limit.
     *
     * @param maxTokens max output tokens; {@code null} uses the endpoint default
     * @return this builder
     */
    public Builder maxTokens(Integer maxTokens) {
      this.maxTokens = maxTokens;
      return this;
    }

    /**
     * Builds the {@link DashboardDispatchRequest}.
     *
     * @return a new request
     */
    public DashboardDispatchRequest build() {
      return new DashboardDispatchRequest(this);
    }
  }
}
