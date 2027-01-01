package com.aytmatech.querier.ai.dispatch;

import com.aytmatech.querier.dashboard.Dashboard;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Result of a dashboard Query-Dispatch request.
 *
 * <p>On success ({@link #isValid()} is {@code true}), {@link #dashboard()} contains a fully
 * compiled {@link Dashboard} built from developer-defined widget query tools. No LLM-generated SQL
 * is ever present — all queries come from {@link
 * com.aytmatech.querier.ai.catalog.QuerierTool}-annotated methods.
 *
 * <pre>{@code
 * DashboardDispatchResult result = querierAi.dashboard(request);
 * if (result.isValid()) {
 *     String html = DashboardRenderer.builder()
 *         .dashboard(result.dashboard().orElseThrow())
 *         .queryRunner(runner)
 *         .build()
 *         .renderHtml();
 * } else {
 *     result.issues().forEach(System.err::println);
 * }
 * }</pre>
 */
public final class DashboardDispatchResult {

  private final String prompt;
  private final Dashboard dashboard;
  private final List<String> issues;
  private final String interpretationNote;

  private DashboardDispatchResult(Builder b) {
    this.prompt = Objects.requireNonNull(b.prompt, "prompt");
    this.dashboard = b.dashboard;
    this.issues = Collections.unmodifiableList(new ArrayList<>(b.issues));
    this.interpretationNote = b.interpretationNote;
  }

  /**
   * Whether the dashboard was successfully built from the catalog tools.
   *
   * @return {@code true} when {@link #dashboard()} is present and {@link #issues()} is empty
   */
  public boolean isValid() {
    return dashboard != null && issues.isEmpty();
  }

  /**
   * The original natural-language dashboard prompt.
   *
   * @return the prompt
   */
  public String prompt() {
    return prompt;
  }

  /**
   * The compiled {@link Dashboard} ready for rendering. Present only when {@link #isValid()} is
   * {@code true}.
   *
   * @return the dashboard or empty
   */
  public Optional<Dashboard> dashboard() {
    return Optional.ofNullable(dashboard);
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
   * Optional note from the LLM explaining how the dashboard prompt was interpreted.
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

  /** Builder for {@link DashboardDispatchResult}. */
  public static final class Builder {

    private String prompt;
    private Dashboard dashboard;
    private final List<String> issues = new ArrayList<>();
    private String interpretationNote;

    private Builder() {}

    /**
     * Sets the original prompt.
     *
     * @param prompt the user's dashboard description
     * @return this builder
     */
    public Builder prompt(String prompt) {
      this.prompt = prompt;
      return this;
    }

    /**
     * Sets the compiled dashboard.
     *
     * @param dashboard the built dashboard
     * @return this builder
     */
    public Builder dashboard(Dashboard dashboard) {
      this.dashboard = dashboard;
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
     * Sets an interpretation note.
     *
     * @param note the note text
     * @return this builder
     */
    public Builder interpretationNote(String note) {
      this.interpretationNote = note;
      return this;
    }

    /**
     * Builds the {@link DashboardDispatchResult}.
     *
     * @return a new result
     */
    public DashboardDispatchResult build() {
      return new DashboardDispatchResult(this);
    }
  }
}
