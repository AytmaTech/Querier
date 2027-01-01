package com.aytmatech.querier.ai.dispatch;

import com.aytmatech.querier.Select;
import com.aytmatech.querier.ai.catalog.ParameterMeta;
import com.aytmatech.querier.ai.catalog.QueryCatalog;
import com.aytmatech.querier.ai.catalog.ResolvedTool;
import com.aytmatech.querier.ai.catalog.ToolParameterValidator;
import com.aytmatech.querier.ai.util.JsontUtils;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.*;

/**
 * Handles tool invocation on behalf of {@link com.aytmatech.querier.ai.QuerierAi} and {@link
 * com.aytmatech.querier.ai.agent.AgentLoop}.
 *
 * <p>Two entry points are provided:
 *
 * <ul>
 *   <li>{@link #fromLlmResponse(String, String, QueryCatalog)} — parses a full LLM dispatch JSON
 *       response and invokes the selected tool.
 *   <li>{@link #invokeWithArgs(String, Map, QueryCatalog)} — invokes a named tool directly with a
 *       pre-parsed argument map; used by the agent loop and dashboard path.
 * </ul>
 */
public final class QueryDispatcher {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private QueryDispatcher() {}

  /**
   * Parses a dispatch LLM response JSON and invokes the selected tool.
   *
   * <p>Expected JSON format:
   *
   * <pre>{@code
   * {"tool":"<name>","arguments":{...},"no_match":false,"note":null}
   * }</pre>
   *
   * @param llmJson raw JSON string from the LLM
   * @param prompt the original user prompt (included in the result for diagnostics)
   * @param catalog the catalog to resolve the tool against
   * @return a {@link DispatchResult}; never {@code null}
   */
  public static DispatchResult fromLlmResponse(
      String llmJson, String prompt, QueryCatalog catalog) {
    DispatchResult.Builder result = DispatchResult.builder().prompt(prompt);

    if (llmJson == null || llmJson.isBlank()) {
      return result.issue("LLM returned an empty response").build();
    }

    JsonNode root;
    try {
      root = MAPPER.readTree(llmJson);
    } catch (Exception e) {
      return result.issue("Failed to parse LLM response as JSON: " + e.getMessage()).build();
    }

    if (root.path("no_match").asBoolean(false)) {
      String note = root.path("note").asText(null);
      if (note != null && !note.isBlank()) result.interpretationNote(note);
      return result
          .issue("No matching tool found: " + (note != null ? note : "unspecified"))
          .build();
    }

    String toolName = root.path("tool").asText(null);
    if (toolName == null || toolName.isBlank()) {
      return result.issue("LLM response missing 'tool' field").build();
    }
    result.toolName(toolName);

    Map<String, Object> rawArgs = JsontUtils.jsonNodeToMap(root.path("arguments"));
    result.args(rawArgs);

    return invokeWithArgs(toolName, rawArgs, catalog, result);
  }

  /**
   * Invokes a named tool directly with a pre-parsed argument map.
   *
   * @param toolName name of the tool to invoke
   * @param rawArgs raw argument values from the LLM (may need coercion)
   * @param catalog the catalog to resolve the tool against
   * @return a {@link DispatchResult}; never {@code null}
   */
  public static DispatchResult invokeWithArgs(
      String toolName, Map<String, Object> rawArgs, QueryCatalog catalog) {
    DispatchResult.Builder result =
        DispatchResult.builder().prompt("").toolName(toolName).args(rawArgs);
    return invokeWithArgs(toolName, rawArgs, catalog, result);
  }

  private static DispatchResult invokeWithArgs(
      String toolName,
      Map<String, Object> rawArgs,
      QueryCatalog catalog,
      DispatchResult.Builder result) {

    Optional<ResolvedTool> resolved = catalog.resolve(toolName);
    if (resolved.isEmpty()) {
      return result
          .issue(
              "Tool '"
                  + toolName
                  + "' not found in catalog. Available tools: "
                  + catalog.toolDefinitions().stream().map(d -> d.name()).toList())
          .build();
    }

    ResolvedTool tool = resolved.get();
    List<String> issues = new ArrayList<>();
    Object[] invokeArgs = coerceArguments(tool, rawArgs, catalog, issues);

    if (!issues.isEmpty()) {
      issues.forEach(result::issue);
      return result.build();
    }

    try {
      if (!tool.method().canAccess(tool.toolObject()) && !tool.method().trySetAccessible()) {
        throw new IllegalStateException("Cannot access method: " + tool.method().getName());
      }
      Select select = (Select) tool.method().invoke(tool.toolObject(), invokeArgs);
      if (select == null) {
        return result.issue("Tool '" + toolName + "' returned null — expected a Select").build();
      }
      return result.query(select).build();
    } catch (Exception e) {
      Throwable cause = e.getCause() != null ? e.getCause() : e;
      return result
          .issue("Tool '" + toolName + "' threw an exception: " + cause.getMessage())
          .build();
    }
  }

  private static Object[] coerceArguments(
      ResolvedTool tool, Map<String, Object> rawArgs, QueryCatalog catalog, List<String> issues) {

    List<ParameterMeta> params = tool.parameters();
    Object[] result = new Object[params.size()];

    for (int i = 0; i < params.size(); i++) {
      ParameterMeta meta = params.get(i);
      Object rawValue = rawArgs.get(meta.name());

      if (rawValue == null && meta.required()) {
        issues.add("Required parameter '" + meta.name() + "' was not supplied by the LLM");
        result[i] = defaultFor(meta.type());
        continue;
      }

      if (rawValue == null) {
        result[i] = meta.optional() ? Optional.empty() : null;
        continue;
      }

      Object coerced;
      try {
        coerced = coerceToType(rawValue, meta.type());
      } catch (Exception e) {
        issues.add(
            "Could not coerce parameter '"
                + meta.name()
                + "' value '"
                + rawValue
                + "' to "
                + meta.type().getSimpleName()
                + ": "
                + e.getMessage());
        result[i] = defaultFor(meta.type());
        continue;
      }

      List<String> validationIssues = runValidators(catalog, tool.name(), meta.name(), coerced);
      if (!validationIssues.isEmpty()) {
        issues.addAll(validationIssues);
        result[i] = coerced;
        continue;
      }

      result[i] = meta.optional() ? Optional.of(coerced) : coerced;
    }

    return result;
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  private static List<String> runValidators(
      QueryCatalog catalog, String toolName, String paramName, Object coercedValue) {
    List<String> issues = new ArrayList<>();
    for (ToolParameterValidator<?> validator : catalog.validatorsFor(toolName, paramName)) {
      try {
        Optional<String> msg = ((ToolParameterValidator) validator).validate(coercedValue);
        msg.ifPresent(issues::add);
      } catch (ClassCastException e) {
        issues.add("Validator type mismatch for parameter '" + paramName + "': " + e.getMessage());
      }
    }
    return issues;
  }

  static Object coerceToType(Object value, Class<?> target) {
    if (value == null) return null;

    if (target == String.class) return value.toString();

    if (target == int.class || target == Integer.class) {
      if (value instanceof Number n) return n.intValue();
      return Integer.parseInt(value.toString().trim());
    }
    if (target == long.class || target == Long.class) {
      if (value instanceof Number n) return n.longValue();
      return Long.parseLong(value.toString().trim());
    }
    if (target == double.class || target == Double.class) {
      if (value instanceof Number n) return n.doubleValue();
      return Double.parseDouble(value.toString().trim());
    }
    if (target == float.class || target == Float.class) {
      if (value instanceof Number n) return n.floatValue();
      return Float.parseFloat(value.toString().trim());
    }
    if (target == boolean.class || target == Boolean.class) {
      if (value instanceof Boolean b) return b;
      return Boolean.parseBoolean(value.toString().trim());
    }
    if (target == LocalDate.class) {
      try {
        return LocalDate.parse(value.toString().trim());
      } catch (DateTimeParseException e) {
        throw new IllegalArgumentException("Invalid ISO-8601 date: '" + value + "'");
      }
    }
    if (target == LocalDateTime.class) {
      try {
        return LocalDateTime.parse(value.toString().trim());
      } catch (DateTimeParseException e) {
        throw new IllegalArgumentException("Invalid ISO-8601 date-time: '" + value + "'");
      }
    }
    if (target == Date.class) {
      try {
        return Date.from(OffsetDateTime.parse(value.toString().trim()).toInstant());
      } catch (DateTimeParseException e) {
        throw new IllegalArgumentException("Invalid ISO-8601 date-time: '" + value + "'");
      }
    }
    if (target.isEnum()) {
      String s = value.toString().trim();
      for (Object constant : target.getEnumConstants()) {
        if (constant.toString().equalsIgnoreCase(s)) return constant;
      }
      throw new IllegalArgumentException(
          "Unknown value '"
              + s
              + "' for enum "
              + target.getSimpleName()
              + ". Valid values: "
              + enumValues(target));
    }

    return value;
  }

  private static Object defaultFor(Class<?> type) {
    if (type == int.class) return 0;
    if (type == long.class) return 0L;
    if (type == double.class) return 0.0;
    if (type == float.class) return 0.0f;
    if (type == boolean.class) return false;
    return null;
  }

  private static String enumValues(Class<?> enumType) {
    StringBuilder sb = new StringBuilder("[");
    Object[] constants = enumType.getEnumConstants();
    for (int i = 0; i < constants.length; i++) {
      if (i > 0) sb.append(", ");
      sb.append(constants[i].toString());
    }
    return sb.append("]").toString();
  }
}
