package com.aytmatech.querier.ai.orchestration;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Immutable key-value context map shared across all agent nodes in a multi-agent execution.
 *
 * <p>Serves two purposes:
 *
 * <ol>
 *   <li>Developer-supplied initial context (tenant ID, fiscal year, region) injected at graph
 *       execution start and visible to every node.
 *   <li>Accumulated node results during execution — each completed node's answer is added under the
 *       node's declared ID, making it available to all subsequent nodes via {@link
 *       #toPromptText()}.
 * </ol>
 *
 * <p>All instances are immutable. Use {@link #plus(String, String)} to produce enriched snapshots
 * without modifying the original.
 */
public final class OrchestrationContext {

  private static final OrchestrationContext EMPTY = new OrchestrationContext(Map.of());

  private final Map<String, String> entries;

  private OrchestrationContext(Map<String, String> entries) {
    this.entries = Collections.unmodifiableMap(new LinkedHashMap<>(entries));
  }

  /**
   * Returns the value for the given key, or empty if not present.
   *
   * @param key the context key
   * @return the value or empty
   */
  public Optional<String> get(String key) {
    return Optional.ofNullable(entries.get(key));
  }

  /**
   * Returns all entries in insertion order. The returned map is unmodifiable.
   *
   * @return unmodifiable insertion-ordered entry map
   */
  public Map<String, String> entries() {
    return entries;
  }

  /**
   * Returns whether this context contains no entries.
   *
   * @return {@code true} if empty
   */
  public boolean isEmpty() {
    return entries.isEmpty();
  }

  /**
   * Returns a formatted string suitable for injection into an agent's prompt. Returns an empty
   * string when the context is empty — nothing is injected.
   *
   * <p>Format:
   *
   * <pre>
   * [EXECUTION CONTEXT]
   * fiscal_year: 2024
   * region: EMEA
   * sales_analysis: Top 5 products are X ($500k)...
   * [/EXECUTION CONTEXT]
   * </pre>
   *
   * @return prompt-ready string; empty when {@link #isEmpty()} is true
   */
  public String toPromptText() {
    if (entries.isEmpty()) return "";
    StringBuilder sb = new StringBuilder("[EXECUTION CONTEXT]\n");
    entries.forEach((k, v) -> sb.append(k).append(": ").append(v).append('\n'));
    sb.append("[/EXECUTION CONTEXT]");
    return sb.toString();
  }

  /**
   * Returns a new context containing all existing entries plus the given key-value pair. The
   * original context is not modified. If the key already exists, the new value replaces it in the
   * returned context.
   *
   * <p>Used by the graph executor to accumulate node answers after each node completes.
   *
   * @param key context key; must not be null or blank
   * @param value context value; must not be null
   * @return a new immutable context with the entry added or replaced
   */
  public OrchestrationContext plus(String key, String value) {
    Objects.requireNonNull(key, "key must not be null");
    Objects.requireNonNull(value, "value must not be null");
    if (key.isBlank()) throw new IllegalArgumentException("key must not be blank");
    Map<String, String> updated = new LinkedHashMap<>(this.entries);
    updated.put(key, value);
    return new OrchestrationContext(updated);
  }

  /**
   * Returns the canonical empty context singleton.
   *
   * @return empty context
   */
  public static OrchestrationContext empty() {
    return EMPTY;
  }

  /**
   * Creates a new builder.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  /** Builder for {@link OrchestrationContext}. */
  public static final class Builder {

    private final Map<String, String> entries = new LinkedHashMap<>();

    private Builder() {}

    /**
     * Adds a key-value entry to the context.
     *
     * @param key context key; must not be null or blank
     * @param value context value; must not be null
     * @return this builder
     */
    public Builder put(String key, String value) {
      Objects.requireNonNull(key, "key must not be null");
      Objects.requireNonNull(value, "value must not be null");
      if (key.isBlank()) throw new IllegalArgumentException("key must not be blank");
      entries.put(key, value);
      return this;
    }

    /**
     * Builds the context.
     *
     * @return a new immutable {@link OrchestrationContext}
     */
    public OrchestrationContext build() {
      return entries.isEmpty() ? EMPTY : new OrchestrationContext(entries);
    }
  }
}
