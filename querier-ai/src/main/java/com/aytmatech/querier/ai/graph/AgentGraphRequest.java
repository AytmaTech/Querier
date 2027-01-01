package com.aytmatech.querier.ai.graph;

import com.aytmatech.querier.ai.orchestration.OrchestrationContext;
import java.util.Objects;

/**
 * Input to a multi-agent graph execution.
 *
 * <p>The {@link AgentGraph} is immutable and may be reused across all requests. Only the prompt,
 * context, and runtime options change per execution.
 *
 * <pre>{@code
 * AgentGraphRequest request = AgentGraphRequest.builder()
 *     .prompt("Full Q4 sales and inventory risk analysis for EMEA")
 *     .graph(GRAPH)
 *     .context(OrchestrationContext.builder()
 *         .put("fiscal_year", "2024")
 *         .put("region", "EMEA")
 *         .build())
 *     .sessionId("analyst-007")
 *     .memoryStore(redisStore)
 *     .maxTotalAgentTurns(60)
 *     .failFast(false)
 *     .listener(sseListener)
 *     .build();
 * }</pre>
 */
public final class AgentGraphRequest {

  private final String prompt;
  private final AgentGraph graph;
  private final OrchestrationContext context;
  private final int maxTotalAgentTurns;
  private final boolean failFast;
  private final Double temperature;
  private final String model;
  private final Integer maxTokens;
  private final String sessionId;
  private final SessionMemoryStore memoryStore;
  private final SessionMemorySummarizer memorySummarizer;
  private final AgentGraphEventListener listener;

  private AgentGraphRequest(Builder b) {
    this.prompt = Objects.requireNonNull(b.prompt, "prompt must not be null");
    this.graph = Objects.requireNonNull(b.graph, "graph must not be null");
    this.context = b.context != null ? b.context : OrchestrationContext.empty();
    this.maxTotalAgentTurns = b.maxTotalAgentTurns;
    this.failFast = b.failFast;
    this.temperature = b.temperature;
    this.model = b.model;
    this.maxTokens = b.maxTokens;
    this.sessionId = b.sessionId;
    this.memoryStore = b.memoryStore;
    this.memorySummarizer = b.memorySummarizer;
    this.listener = b.listener != null ? b.listener : NoOpListener.INSTANCE;
  }

  /**
   * @return the natural-language user prompt
   */
  public String prompt() {
    return prompt;
  }

  /**
   * @return the execution graph
   */
  public AgentGraph graph() {
    return graph;
  }

  /**
   * @return the initial context; never null
   */
  public OrchestrationContext context() {
    return context;
  }

  /**
   * Global safety ceiling for the total number of AgentLoop turns across the entire graph. Must be
   * {@code >= 1}. Default: {@code 50}.
   *
   * @return max total agent turns
   */
  public int maxTotalAgentTurns() {
    return maxTotalAgentTurns;
  }

  /**
   * When {@code true} (default), if any node fails, all dependent nodes are skipped immediately.
   * When {@code false}, execution continues with available results.
   *
   * @return fail-fast flag
   */
  public boolean failFast() {
    return failFast;
  }

  /**
   * @return fallback sampling temperature; {@code null} → endpoint default
   */
  public Double temperature() {
    return temperature;
  }

  /**
   * @return fallback model name; {@code null} → endpoint default
   */
  public String model() {
    return model;
  }

  /**
   * @return fallback max-tokens; {@code null} → endpoint default
   */
  public Integer maxTokens() {
    return maxTokens;
  }

  /**
   * @return session ID for memory persistence; {@code null} → no session memory
   */
  public String sessionId() {
    return sessionId;
  }

  /**
   * @return the session memory store; {@code null} → no persistence
   */
  public SessionMemoryStore memoryStore() {
    return memoryStore;
  }

  /**
   * @return the session memory summarizer; {@code null} → save final answer
   */
  public SessionMemorySummarizer memorySummarizer() {
    return memorySummarizer;
  }

  /**
   * @return the event listener; never null (uses no-op when not configured)
   */
  public AgentGraphEventListener listener() {
    return listener;
  }

  /**
   * Creates a new {@link Builder}.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  /** No-op listener singleton. */
  private static final class NoOpListener implements AgentGraphEventListener {
    static final NoOpListener INSTANCE = new NoOpListener();

    private NoOpListener() {}
  }

  /** Builder for {@link AgentGraphRequest}. */
  public static final class Builder {

    private String prompt;
    private AgentGraph graph;
    private OrchestrationContext context;
    private int maxTotalAgentTurns = 50;
    private boolean failFast = true;
    private Double temperature;
    private String model;
    private Integer maxTokens;
    private String sessionId;
    private SessionMemoryStore memoryStore;
    private SessionMemorySummarizer memorySummarizer;
    private AgentGraphEventListener listener;

    private Builder() {}

    /**
     * @param prompt the natural-language user prompt
     * @return this builder
     */
    public Builder prompt(String prompt) {
      this.prompt = prompt;
      return this;
    }

    /**
     * @param graph the execution graph
     * @return this builder
     */
    public Builder graph(AgentGraph graph) {
      this.graph = graph;
      return this;
    }

    /**
     * @param context the initial context; may be null for empty context
     * @return this builder
     */
    public Builder context(OrchestrationContext context) {
      this.context = context;
      return this;
    }

    /**
     * @param failFast when {@code true} (default), if any node fails, all dependent nodes are
     *     skipped immediately. When {@code false}, execution continues with available results.
     * @return this builder
     */
    public Builder failFast(boolean failFast) {
      this.failFast = failFast;
      return this;
    }

    /**
     * @param temperature fallback sampling temperature; {@code null} → endpoint default
     * @return this builder
     */
    public Builder temperature(Double temperature) {
      this.temperature = temperature;
      return this;
    }

    /**
     * @param model fallback model name; {@code null} → endpoint default
     * @return this builder
     */
    public Builder model(String model) {
      this.model = model;
      return this;
    }

    /**
     * @param maxTokens fallback max-tokens; {@code null} → endpoint default
     * @return this builder
     */
    public Builder maxTokens(Integer maxTokens) {
      this.maxTokens = maxTokens;
      return this;
    }

    /**
     * @param sessionId session ID for memory persistence; {@code null} → no session memory
     * @return this builder
     */
    public Builder sessionId(String sessionId) {
      this.sessionId = sessionId;
      return this;
    }

    /**
     * @param store session memory store; {@code null} → no persistence
     * @return this builder
     */
    public Builder memoryStore(SessionMemoryStore store) {
      this.memoryStore = store;
      return this;
    }

    /**
     * @param summarizer session memory summarizer; {@code null} → save final answer
     * @return this builder
     */
    public Builder memorySummarizer(SessionMemorySummarizer summarizer) {
      this.memorySummarizer = summarizer;
      return this;
    }

    /**
     * @param listener event listener; {@code null} → no-op listener
     * @return this builder
     */
    public Builder listener(AgentGraphEventListener listener) {
      this.listener = listener;
      return this;
    }

    /**
     * Sets the global agent turn ceiling. Must be {@code >= 1}. Default: {@code 50}.
     *
     * @param max the ceiling
     * @return this builder
     */
    public Builder maxTotalAgentTurns(int max) {
      if (max < 1) throw new IllegalArgumentException("maxTotalAgentTurns must be >= 1");
      this.maxTotalAgentTurns = max;
      return this;
    }

    /**
     * Builds the request.
     *
     * @return a new request
     * @throws NullPointerException if {@code prompt} or {@code graph} is null
     */
    public AgentGraphRequest build() {
      return new AgentGraphRequest(this);
    }
  }
}
