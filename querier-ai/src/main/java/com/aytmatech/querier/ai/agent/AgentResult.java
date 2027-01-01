package com.aytmatech.querier.ai.agent;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Result of a completed agent session.
 *
 * <p>On success ({@link #isValid()} is {@code true}), {@link #answer()} contains the LLM's
 * synthesised final answer. {@link #turns()} holds the full ordered trace of tool calls made during
 * the session — useful for audit logging, debugging, and UI display.
 *
 * <pre>{@code
 * AgentResult result = querierAi.agent(request);
 * if (result.isValid()) {
 *     System.out.println(result.answer().orElseThrow());
 *     result.turns().forEach(t ->
 *         log.info("Called {}: {} rows returned", t.toolName(), t.rows().size()));
 * } else {
 *     result.issues().forEach(System.err::println);
 * }
 * }</pre>
 */
public final class AgentResult {

  private final String prompt;
  private final List<AgentTurn> turns;
  private final String answer;
  private final List<String> issues;

  private AgentResult(Builder b) {
    this.prompt = Objects.requireNonNull(b.prompt, "prompt");
    this.turns = Collections.unmodifiableList(new ArrayList<>(b.turns));
    this.answer = b.answer;
    this.issues = Collections.unmodifiableList(new ArrayList<>(b.issues));
  }

  /**
   * Whether the agent completed successfully with a final answer.
   *
   * @return {@code true} when {@link #answer()} is present and {@link #issues()} is empty
   */
  public boolean isValid() {
    return answer != null && issues.isEmpty();
  }

  /**
   * The original natural-language prompt.
   *
   * @return the prompt
   */
  public String prompt() {
    return prompt;
  }

  /**
   * The LLM's synthesised final answer. Present only when {@link #isValid()} is {@code true}.
   *
   * @return the answer or empty
   */
  public Optional<String> answer() {
    return Optional.ofNullable(answer);
  }

  /**
   * The ordered trace of all tool calls made during this agent session.
   *
   * @return unmodifiable list of turns; may be empty if the agent failed before its first tool call
   */
  public List<AgentTurn> turns() {
    return turns;
  }

  /**
   * Structured issues describing what went wrong. Non-empty when {@link #isValid()} is {@code
   * false}.
   *
   * @return unmodifiable list of issue messages
   */
  public List<String> issues() {
    return issues;
  }

  /**
   * Creates a new {@link Builder}.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  /** Builder for {@link AgentResult}. */
  public static final class Builder {

    private String prompt;
    private final List<AgentTurn> turns = new ArrayList<>();
    private String answer;
    private final List<String> issues = new ArrayList<>();

    private Builder() {}

    /**
     * Sets the original prompt.
     *
     * @param prompt the original user question
     * @return this builder
     */
    public Builder prompt(String prompt) {
      this.prompt = prompt;
      return this;
    }

    /**
     * Adds a completed agent turn to the trace.
     *
     * @param turn the turn to append
     * @return this builder
     */
    public Builder turn(AgentTurn turn) {
      if (turn != null) this.turns.add(turn);
      return this;
    }

    /**
     * Sets the LLM's final synthesised answer.
     *
     * @param answer the answer text
     * @return this builder
     */
    public Builder answer(String answer) {
      this.answer = answer;
      return this;
    }

    /**
     * Adds an issue message.
     *
     * @param issue the issue description
     * @return this builder
     */
    public Builder issue(String issue) {
      if (issue != null && !issue.isBlank()) this.issues.add(issue);
      return this;
    }

    /**
     * Builds the {@link AgentResult}.
     *
     * @return a new result
     */
    public AgentResult build() {
      return new AgentResult(this);
    }
  }
}
