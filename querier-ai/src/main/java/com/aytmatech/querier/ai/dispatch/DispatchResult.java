package com.aytmatech.querier.ai.dispatch;

import com.aytmatech.querier.Select;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Result of a single-turn Query-Dispatch request.
 *
 * <p>On success ({@link #isValid()} is {@code true}), {@link #query()} contains the {@link Select}
 * built by the developer's {@link com.aytmatech.querier.ai.catalog.QuerierTool}-annotated method.
 * No raw SQL is exposed — SQL is an implementation detail of the developer's catalog method.
 *
 * <pre>{@code
 * DispatchResult result = querierAi.dispatch(request);
 * if (result.isValid()) {
 *     List<Map<String, Object>> rows = queryRunner.run(result.query().orElseThrow());
 * } else {
 *     result.issues().forEach(System.err::println);
 * }
 * }</pre>
 */
public final class DispatchResult {

  private final String prompt;
  private final String toolName;
  private final Map<String, Object> args;
  private final Select query;
  private final List<String> issues;
  private final String interpretationNote;

  private DispatchResult(Builder b) {
    this.prompt = Objects.requireNonNull(b.prompt, "prompt");
    this.toolName = b.toolName;
    this.args = Collections.unmodifiableMap(new LinkedHashMap<>(b.args));
    this.query = b.query;
    this.issues = Collections.unmodifiableList(new ArrayList<>(b.issues));
    this.interpretationNote = b.interpretationNote;
  }

  /**
   * Whether the dispatch succeeded and the query is ready to execute.
   *
   * @return {@code true} when {@link #query()} is present and {@link #issues()} is empty
   */
  public boolean isValid() {
    return query != null && issues.isEmpty();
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
   * The name of the tool the LLM selected, if any.
   *
   * @return tool name or empty when no tool matched
   */
  public Optional<String> toolName() {
    return Optional.ofNullable(toolName);
  }

  /**
   * The LLM-supplied arguments, coerced to Java types. Present even on failure, for diagnostics.
   *
   * @return unmodifiable argument map; may be empty
   */
  public Map<String, Object> args() {
    return args;
  }

  /**
   * The {@link Select} built by the developer's catalog method. Present only when {@link
   * #isValid()} is {@code true}.
   *
   * @return the compiled query or empty
   */
  public Optional<Select> query() {
    return Optional.ofNullable(query);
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
   * Optional note from the LLM explaining why no tool matched or how it interpreted the prompt.
   *
   * @return note or empty
   */
  public Optional<String> interpretationNote() {
    return Optional.ofNullable(interpretationNote);
  }

  /**
   * Creates a new {@link Builder}.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  /** Builder for {@link DispatchResult}. */
  public static final class Builder {

    private String prompt;
    private String toolName;
    private final Map<String, Object> args = new LinkedHashMap<>();
    private Select query;
    private final List<String> issues = new ArrayList<>();
    private String interpretationNote;

    private Builder() {}

    /**
     * Sets the prompt.
     *
     * @param prompt the original user prompt
     * @return this builder
     */
    public Builder prompt(String prompt) {
      this.prompt = prompt;
      return this;
    }

    /**
     * Sets the selected tool name.
     *
     * @param toolName the name of the tool called
     * @return this builder
     */
    public Builder toolName(String toolName) {
      this.toolName = toolName;
      return this;
    }

    /**
     * Records the coerced arguments.
     *
     * @param args argument map
     * @return this builder
     */
    public Builder args(Map<String, Object> args) {
      if (args != null) this.args.putAll(args);
      return this;
    }

    /**
     * Sets the compiled {@link Select} query.
     *
     * @param query the Select built by the catalog method
     * @return this builder
     */
    public Builder query(Select query) {
      this.query = query;
      return this;
    }

    /**
     * Adds a validation or dispatch issue.
     *
     * @param issue the issue message
     * @return this builder
     */
    public Builder issue(String issue) {
      if (issue != null && !issue.isBlank()) this.issues.add(issue);
      return this;
    }

    /**
     * Sets an optional interpretation note from the LLM.
     *
     * @param note the note text
     * @return this builder
     */
    public Builder interpretationNote(String note) {
      this.interpretationNote = note;
      return this;
    }

    /**
     * Builds the {@link DispatchResult}.
     *
     * @return a new result
     */
    public DispatchResult build() {
      return new DispatchResult(this);
    }
  }
}
