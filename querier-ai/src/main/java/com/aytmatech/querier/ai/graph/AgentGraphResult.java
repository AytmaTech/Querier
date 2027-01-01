package com.aytmatech.querier.ai.graph;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Result of a multi-agent graph execution.
 *
 * <p>{@link #traces()} contains all executed (and skipped) nodes in topological order. Pattern
 * matching over the sealed {@link AgentNodeTrace} hierarchy gives full access to every tool call,
 * result row, and sub-agent invocation in the execution.
 *
 * <pre>{@code
 * AgentGraphResult result = querierAi.runGraph(request);
 * if (result.isValid()) {
 *     System.out.println(result.answer().orElseThrow());
 *     System.out.printf("Total tool calls: %d%n", result.totalToolTurns());
 * } else {
 *     result.issues().forEach(System.err::println);
 * }
 * }</pre>
 */
public final class AgentGraphResult {

  private final String prompt;
  private final String endNodeId;
  private final List<AgentNodeTrace> traces;
  private final List<String> issues;

  private AgentGraphResult(Builder b) {
    this.prompt = Objects.requireNonNull(b.prompt, "prompt must not be null");
    this.endNodeId = Objects.requireNonNull(b.endNodeId, "endNodeId must not be null");
    this.traces = Collections.unmodifiableList(new ArrayList<>(b.traces));
    this.issues = Collections.unmodifiableList(new ArrayList<>(b.issues));
  }

  /**
   * Whether the execution completed successfully — the end node is valid and there are no
   * executor-level issues.
   *
   * @return {@code true} on full success
   */
  public boolean isValid() {
    if (!issues.isEmpty()) return false;
    return traceFor(endNodeId).map(AgentNodeTrace::isValid).orElse(false);
  }

  /**
   * The original user prompt.
   *
   * @return the prompt
   */
  public String prompt() {
    return prompt;
  }

  /**
   * The end node's answer. Present only when {@link #isValid()} is {@code true}.
   *
   * @return the final answer or empty
   */
  public Optional<String> answer() {
    return traceFor(endNodeId).flatMap(AgentNodeTrace::answer);
  }

  /**
   * All node traces in topological execution order.
   *
   * @return unmodifiable ordered list of traces
   */
  public List<AgentNodeTrace> traces() {
    return traces;
  }

  /**
   * Looks up a specific node's trace by its declared ID.
   *
   * @param nodeId the node ID to look up
   * @return the trace, or empty if no trace exists for that ID
   */
  public Optional<AgentNodeTrace> traceFor(String nodeId) {
    return traces.stream().filter(t -> t.nodeId().equals(nodeId)).findFirst();
  }

  /**
   * Top-level execution issues not tied to a specific node (global limit exceeded, etc.).
   *
   * @return unmodifiable list of issue messages
   */
  public List<String> issues() {
    return issues;
  }

  /**
   * Sum of all {@link com.aytmatech.querier.ai.agent.AgentTurn} counts across all {@link
   * LeafNodeTrace} instances in the execution. Represents the total number of LLM calls made by
   * leaf agents.
   *
   * @return total tool turns
   */
  public int totalToolTurns() {
    return traces.stream()
        .filter(LeafNodeTrace.class::isInstance)
        .mapToInt(t -> ((LeafNodeTrace) t).agentResult().turns().size())
        .sum();
  }

  /**
   * Count of {@link LeafNodeTrace} instances — individual leaf agent runs (excludes skipped and
   * orchestrated).
   *
   * @return leaf agent run count
   */
  public int totalLeafAgentRuns() {
    return (int) traces.stream().filter(LeafNodeTrace.class::isInstance).count();
  }

  /**
   * Count of {@link OrchestratorNodeTrace} instances — orchestrator node runs.
   *
   * @return orchestrator run count
   */
  public int totalOrchestratorRuns() {
    return (int) traces.stream().filter(OrchestratorNodeTrace.class::isInstance).count();
  }

  /**
   * Creates a new {@link Builder}.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  /** Builder for {@link AgentGraphResult}. */
  public static final class Builder {

    private String prompt;
    private String endNodeId;
    private final List<AgentNodeTrace> traces = new ArrayList<>();
    private final List<String> issues = new ArrayList<>();

    private Builder() {}

    /**
     * Sets the original user prompt.
     *
     * @param prompt the prompt
     * @return this builder
     */
    public Builder prompt(String prompt) {
      this.prompt = prompt;
      return this;
    }

    /**
     * Sets the end node ID whose answer is the graph's final answer.
     *
     * @param endNodeId the end node ID
     * @return this builder
     */
    public Builder endNodeId(String endNodeId) {
      this.endNodeId = endNodeId;
      return this;
    }

    /**
     * Adds a node trace.
     *
     * @param trace the trace to add
     * @return this builder
     */
    public Builder trace(AgentNodeTrace trace) {
      if (trace != null) this.traces.add(trace);
      return this;
    }

    /**
     * Adds an executor-level issue.
     *
     * @param issue the issue message; blank or null values are ignored
     * @return this builder
     */
    public Builder issue(String issue) {
      if (issue != null && !issue.isBlank()) this.issues.add(issue);
      return this;
    }

    /**
     * Builds the result.
     *
     * @return a new {@link AgentGraphResult}
     */
    public AgentGraphResult build() {
      return new AgentGraphResult(this);
    }
  }
}
