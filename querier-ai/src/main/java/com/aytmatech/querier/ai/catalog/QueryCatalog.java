package com.aytmatech.querier.ai.catalog;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Registry of developer-defined, LLM-dispatchable query tools.
 *
 * <p>Built from plain Java objects whose methods are annotated with {@link QuerierTool}. Parameter
 * validators are attached per tool and parameter at build time — entirely in developer code, not in
 * annotations — keeping validation fully testable and auditable.
 *
 * <p>Typical usage:
 *
 * <pre>{@code
 * QueryCatalog catalog = QueryCatalog.builder()
 *     .tools(new SalesQueries())
 *     .tools(new InventoryQueries())
 *     .validator("topCustomers", "limit",
 *         ToolParameterValidator.of(n -> (int) n >= 1 && (int) n <= 100,
 *                                   "limit must be between 1 and 100"))
 *     .build();
 * }</pre>
 */
public final class QueryCatalog {

  private final Map<String, ResolvedTool> tools;
  private final Map<String, Map<String, List<ToolParameterValidator<?>>>> validators;

  private QueryCatalog(Builder b) {
    this.tools = Collections.unmodifiableMap(new LinkedHashMap<>(b.tools));
    this.validators = Collections.unmodifiableMap(copyValidators(b.validators));
  }

  private Map<String, Map<String, List<ToolParameterValidator<?>>>> copyValidators(
      Map<String, Map<String, List<ToolParameterValidator<?>>>> src) {
    Map<String, Map<String, List<ToolParameterValidator<?>>>> copy = new LinkedHashMap<>();
    src.forEach(
        (tool, params) -> {
          Map<String, List<ToolParameterValidator<?>>> paramCopy = new LinkedHashMap<>();
          params.forEach((param, vs) -> paramCopy.put(param, List.copyOf(vs)));
          copy.put(tool, Collections.unmodifiableMap(paramCopy));
        });
    return copy;
  }

  /**
   * Returns all {@link ToolDefinition}s in registration order. These are sent to the LLM to
   * describe the available query tools.
   *
   * @return unmodifiable ordered list of tool definitions
   */
  public List<ToolDefinition> toolDefinitions() {
    List<ToolDefinition> defs = new ArrayList<>();
    tools.values().forEach(t -> defs.add(t.definition()));
    return Collections.unmodifiableList(defs);
  }

  /**
   * Resolves a tool by name.
   *
   * @param toolName the tool name as declared in {@link QuerierTool#name()} or the method name
   * @return the resolved tool, or empty if no tool with that name is registered
   */
  public Optional<ResolvedTool> resolve(String toolName) {
    return Optional.ofNullable(tools.get(toolName));
  }

  /**
   * Returns all validators registered for the given tool parameter. The parameter is identified by
   * its Java name (requires {@code -parameters} compiler flag) or its positional name ({@code
   * arg0}, {@code arg1}, etc.).
   *
   * @param toolName tool name
   * @param paramName parameter name
   * @return unmodifiable list of validators; empty if none registered
   */
  public List<ToolParameterValidator<?>> validatorsFor(String toolName, String paramName) {
    Map<String, List<ToolParameterValidator<?>>> paramMap = validators.get(toolName);
    if (paramMap == null) return List.of();
    List<ToolParameterValidator<?>> vs = paramMap.get(paramName);
    return vs != null ? vs : List.of();
  }

  /**
   * Returns whether this catalog contains any registered tools.
   *
   * @return {@code true} if at least one tool is registered
   */
  public boolean isEmpty() {
    return tools.isEmpty();
  }

  /**
   * Returns the number of registered tools.
   *
   * @return tool count
   */
  public int size() {
    return tools.size();
  }

  /**
   * Creates a new {@link Builder}.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  /** Builder for {@link QueryCatalog}. */
  public static final class Builder {

    private final Map<String, ResolvedTool> tools = new LinkedHashMap<>();
    private final Map<String, Map<String, List<ToolParameterValidator<?>>>> validators =
        new HashMap<>();

    private Builder() {}

    /**
     * Registers all {@link QuerierTool}-annotated methods on the given object. Multiple calls
     * accumulate tools; a later registration with a duplicate name replaces the earlier one.
     *
     * @param toolObject any plain Java object with {@link QuerierTool}-annotated methods
     * @return this builder
     * @throws IllegalArgumentException if any annotated method does not return {@link
     *     com.aytmatech.querier.Select}
     */
    public Builder tools(Object toolObject) {
      Objects.requireNonNull(toolObject, "toolObject must not be null");
      List<ResolvedTool> resolved = QueryCatalogInspector.inspect(toolObject);
      resolved.forEach(t -> tools.put(t.name(), t));
      return this;
    }

    /**
     * Attaches a validator to a specific parameter of a named tool. The parameter is identified by
     * its Java name (available when the caller is compiled with {@code -parameters}) or its
     * positional name ({@code arg0}, {@code arg1}, etc.). Multiple validators for the same
     * tool+param are all run in registration order.
     *
     * @param toolName the tool name (matches {@link QuerierTool#name()} or the method name)
     * @param paramName the parameter name or positional index name
     * @param validator the validator function
     * @param <T> the parameter value type
     * @return this builder
     */
    public <T> Builder validator(
        String toolName, String paramName, ToolParameterValidator<T> validator) {
      Objects.requireNonNull(toolName, "toolName");
      Objects.requireNonNull(paramName, "paramName");
      Objects.requireNonNull(validator, "validator");
      validators
          .computeIfAbsent(toolName, k -> new LinkedHashMap<>())
          .computeIfAbsent(paramName, k -> new ArrayList<>())
          .add(validator);
      return this;
    }

    /**
     * Builds and returns the {@link QueryCatalog}.
     *
     * @return a new {@link QueryCatalog}
     * @throws IllegalStateException if no tools were registered
     */
    public QueryCatalog build() {
      if (tools.isEmpty()) {
        throw new IllegalStateException(
            "QueryCatalog requires at least one @QuerierTool-annotated method");
      }
      return new QueryCatalog(this);
    }
  }
}
