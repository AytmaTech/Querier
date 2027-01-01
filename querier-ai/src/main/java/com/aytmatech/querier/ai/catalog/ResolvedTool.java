package com.aytmatech.querier.ai.catalog;

import java.lang.reflect.Method;
import java.util.List;
import java.util.Objects;

/**
 * A fully resolved {@link QuerierTool}-annotated method ready for invocation.
 *
 * <p>Produced by {@link QueryCatalogInspector} and stored in {@link QueryCatalog}. Used internally
 * by {@link com.aytmatech.querier.ai.dispatch.QueryDispatcher} to invoke the tool and by {@link
 * QueryCatalog} to look up validators.
 *
 * @param name the tool's resolved name (from annotation or method name)
 * @param method the reflective handle to the tool method
 * @param toolObject the object instance on which the method is invoked
 * @param parameters ordered metadata for each method parameter
 * @param definition the LLM-facing tool descriptor
 */
public record ResolvedTool(
    String name,
    Method method,
    Object toolObject,
    List<ParameterMeta> parameters,
    ToolDefinition definition) {

  /**
   * Compact constructor for null-checks.
   *
   * @param name the tool's resolved name (from annotation or method name)
   * @param method the reflective handle to the tool method
   * @param toolObject the object instance on which the method is invoked
   * @param parameters ordered metadata for each method parameter
   * @param definition the LLM-facing tool descriptor
   */
  public ResolvedTool {
    Objects.requireNonNull(name, "name");
    method = copyMethod(Objects.requireNonNull(method, "Method must not be null"));
    Objects.requireNonNull(toolObject, "toolObject");
    parameters = List.copyOf(parameters);
    Objects.requireNonNull(definition, "definition");
  }

  /**
   * Custom accessor for the reflective Method handle. Returns a fresh copy of the Method so callers
   * cannot call record.targetMethod().setAccessible(true) and mutate the stored instance.
   *
   * @return a fresh copy of the Method so callers cannot call
   *     record.targetMethod().setAccessible(true) and mutate the stored instance.
   */
  @Override
  public Method method() {
    return copyMethod(this.method);
  }

  private Method copyMethod(Method original) {
    try {
      return original
          .getDeclaringClass()
          .getDeclaredMethod(original.getName(), original.getParameterTypes());
    } catch (NoSuchMethodException e) {
      throw new IllegalStateException("Could not copy method: " + original, e);
    }
  }
}
