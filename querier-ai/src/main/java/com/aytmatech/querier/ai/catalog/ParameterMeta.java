package com.aytmatech.querier.ai.catalog;

import java.util.Objects;

/**
 * Metadata for a single parameter of a {@link QuerierTool}-annotated method.
 *
 * <p>Used internally by {@link QueryCatalogInspector} and {@link
 * com.aytmatech.querier.ai.dispatch.QueryDispatcher} for schema generation and argument coercion.
 *
 * @param name parameter name; actual Java name when compiled with {@code -parameters}, otherwise
 *     {@code arg0}, {@code arg1}, etc.
 * @param type the Java type of the parameter (for {@link java.util.Optional} parameters, this is
 *     the inner type {@code T})
 * @param required whether the LLM must supply a value for this parameter
 * @param description LLM-facing description from {@link QuerierParam#description()}
 * @param optional whether the original Java parameter type is {@link java.util.Optional}
 */
public record ParameterMeta(
    String name, Class<?> type, boolean required, String description, boolean optional) {

  /**
   * Compact constructor for null-checks.
   *
   * @param name parameter name
   * @param type the Java type of the parameter
   * @param required whether the LLM must supply a value for this parameter
   * @param description LLM-facing description
   * @param optional whether the original Java parameter type is {@link java.util.Optional}
   */
  public ParameterMeta {
    Objects.requireNonNull(name, "name");
    Objects.requireNonNull(type, "type");
  }
}
