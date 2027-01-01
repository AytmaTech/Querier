package com.aytmatech.querier.ai.util;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.LinkedHashMap;
import java.util.Map;

/** Utility class for parsing arguments from a JSON node into a Map. */
public final class JsontUtils {

  private JsontUtils() {}

  /**
   * Parses a JSON node into a {@code Map<String, Object>}.
   *
   * @param jsonNode the JSON node containing the data to parse
   * @return a Map containing the parsed data, with keys as Strings and values as Objects
   */
  public static Map<String, Object> jsonNodeToMap(JsonNode jsonNode) {
    Map<String, Object> map = new LinkedHashMap<>();
    if (jsonNode == null || jsonNode.isNull() || jsonNode.isMissingNode()) {
      return map;
    }
    for (Map.Entry<String, JsonNode> property : jsonNode.properties()) {
      JsonNode v = property.getValue();
      Object value;
      if (v.isNull()) value = null;
      else if (v.isBoolean()) value = v.asBoolean();
      else if (v.isInt()) value = v.asInt();
      else if (v.isLong()) value = v.asLong();
      else if (v.isDouble() || v.isFloat()) value = v.asDouble();
      else if (v.isNumber()) value = v.numberValue();
      else value = v.asText();
      map.put(property.getKey(), value);
    }
    return map;
  }

  /**
   * Checks if the given text is a valid JSON string by verifying if it starts with '{' and ends
   * with '}' (for JSON objects) or starts with '[' and ends with ']' (for JSON arrays).
   *
   * @param text the text to check for valid JSON format
   * @return true if the text is a valid JSON string, false otherwise
   */
  public static boolean isValidJson(String text) {
    if (text == null) return false;
    String t = text.strip();
    return (t.startsWith("{") && t.endsWith("}")) || (t.startsWith("[") && t.endsWith("]"));
  }
}
