package com.aytmatech.querier.ai.catalog;

import java.util.Objects;

/**
 * Immutable descriptor of a single query tool as presented to the LLM.
 *
 * <p>Built by {@link QueryCatalogInspector} from {@link QuerierTool}-annotated methods. The {@link
 * #parametersJsonSchema()} field is a JSON Schema {@code object} string describing the tool's
 * accepted parameters.
 */
public record ToolDefinition(String name, String description, String parametersJsonSchema) {

  /**
   * Constructs a {@link ToolDefinition}.
   *
   * @param name unique tool name; must not be blank
   * @param description LLM-facing description; must not be blank
   * @param parametersJsonSchema JSON Schema {@code object} string for the tool's parameters
   */
  public ToolDefinition {
    Objects.requireNonNull(name, "name");
    Objects.requireNonNull(description, "description");
    Objects.requireNonNull(parametersJsonSchema, "parametersJsonSchema");
    if (name.isBlank()) throw new IllegalArgumentException("ToolDefinition name must not be blank");
    if (description.isBlank())
      throw new IllegalArgumentException("ToolDefinition description must not be blank");
  }
}
