package com.aytmatech.querier.ai.agent;

import com.aytmatech.querier.Select;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * An immutable record of a single tool call made during an agent session.
 *
 * <p>Contains the tool that was called, the arguments supplied by the LLM, the {@link Select} built
 * by the catalog method, and the rows returned to the LLM after execution. This full trace is
 * available on {@link AgentResult#turns()} for audit logging, debugging, and UI display.
 *
 * @param toolName the name of the tool that was called
 * @param arguments the LLM-supplied arguments, coerced to Java types
 * @param query the {@link Select} built by the {@link
 *     com.aytmatech.querier.ai.catalog.QuerierTool}-annotated method
 * @param rows the rows returned by {@link com.aytmatech.querier.QueryRunner#run(Select)} and fed
 *     back to the LLM; truncated to 200 rows
 */
public record AgentTurn(
    String toolName, Map<String, Object> arguments, Select query, List<Map<String, Object>> rows) {

  /**
   * Compact constructor for null-checks and defensive copies.
   *
   * @param toolName the name of the tool that was called
   * @param arguments the LLM-supplied arguments, coerced to Java types
   * @param query the {@link Select} built by the {@link
   *     com.aytmatech.querier.ai.catalog.QuerierTool}-annotated method
   * @param rows the rows returned by {@link com.aytmatech.querier.QueryRunner#run(Select)} and fed
   *     back to the LLM; truncated to 200 rows
   */
  public AgentTurn {
    Objects.requireNonNull(toolName, "toolName");
    Objects.requireNonNull(query, "query");
    arguments = arguments != null ? Map.copyOf(arguments) : Map.of();
    rows = rows != null ? List.copyOf(rows) : List.of();
  }
}
