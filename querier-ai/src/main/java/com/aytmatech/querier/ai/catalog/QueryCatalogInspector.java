package com.aytmatech.querier.ai.catalog;

import com.aytmatech.querier.Select;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.lang.reflect.Method;
import java.lang.reflect.Parameter;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/** Inspects objects for {@link QuerierTool}-annotated methods and builds {@link ResolvedTool}s. */
final class QueryCatalogInspector {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private QueryCatalogInspector() {}

  /**
   * Scans {@code toolObject} and its class hierarchy for {@link QuerierTool}-annotated methods.
   *
   * @throws IllegalArgumentException if any annotated method does not return {@link Select}
   */
  static List<ResolvedTool> inspect(Object toolObject) {
    List<ResolvedTool> tools = new ArrayList<>();
    Set<String> seen = new HashSet<>();

    Class<?> current = toolObject.getClass();
    while (current != null && current != Object.class) {
      for (Method method : current.getDeclaredMethods()) {
        QuerierTool annotation = method.getAnnotation(QuerierTool.class);
        if (annotation == null) continue;

        String toolName = annotation.name().isBlank() ? method.getName() : annotation.name();
        if (!seen.add(toolName)) continue;

        if (!Select.class.isAssignableFrom(method.getReturnType())) {
          throw new IllegalArgumentException(
              "Method '"
                  + method.getName()
                  + "' on "
                  + toolObject.getClass().getSimpleName()
                  + " is annotated with @QuerierTool but does not return Select (found: "
                  + method.getReturnType().getSimpleName()
                  + ")");
        }

        List<ParameterMeta> params = buildParameterMetas(method);
        String jsonSchema = buildJsonSchema(params);
        ToolDefinition definition =
            new ToolDefinition(toolName, annotation.description(), jsonSchema);

        tools.add(new ResolvedTool(toolName, method, toolObject, params, definition));
      }
      current = current.getSuperclass();
    }
    return tools;
  }

  private static List<ParameterMeta> buildParameterMetas(Method method) {
    List<ParameterMeta> metas = new ArrayList<>();
    Parameter[] javaParams = method.getParameters();
    for (Parameter p : javaParams) {
      QuerierParam qp = p.getAnnotation(QuerierParam.class);
      String description = qp != null ? qp.description() : "";

      boolean isOptional = p.getType() == Optional.class;
      Class<?> type = p.getType();
      boolean required = !isOptional && (qp == null || qp.required());

      if (isOptional) {
        type = resolveOptionalInnerType(p);
      }

      metas.add(new ParameterMeta(p.getName(), type, required, description, isOptional));
    }
    return metas;
  }

  private static Class<?> resolveOptionalInnerType(Parameter p) {
    Type generic = p.getParameterizedType();
    if (generic instanceof ParameterizedType pt) {
      Type arg = pt.getActualTypeArguments()[0];
      if (arg instanceof Class<?> cls) return cls;
    }
    return String.class; // fallback
  }

  private static String buildJsonSchema(List<ParameterMeta> params) {
    ObjectNode schema = MAPPER.createObjectNode();
    schema.put("type", "object");

    ObjectNode properties = schema.putObject("properties");
    ArrayNode required = MAPPER.createArrayNode();

    for (ParameterMeta meta : params) {
      ObjectNode prop = properties.putObject(meta.name());
      applyTypeInfo(prop, meta.type());
      if (!meta.description().isEmpty()) {
        prop.put("description", meta.description());
      }
      if (meta.required()) {
        required.add(meta.name());
      }
    }

    if (required.size() > 0) {
      schema.set("required", required);
    }
    schema.put("additionalProperties", false);

    try {
      return MAPPER.writeValueAsString(schema);
    } catch (Exception e) {
      return "{}";
    }
  }

  private static void applyTypeInfo(ObjectNode prop, Class<?> type) {
    if (type == int.class || type == Integer.class || type == long.class || type == Long.class) {
      prop.put("type", "integer");
    } else if (type == double.class
        || type == Double.class
        || type == float.class
        || type == Float.class) {
      prop.put("type", "number");
    } else if (type == boolean.class || type == Boolean.class) {
      prop.put("type", "boolean");
    } else if (type == LocalDate.class) {
      prop.put("type", "string");
      prop.put("format", "date");
    } else if (type == LocalDateTime.class || type == Date.class) {
      prop.put("type", "string");
      prop.put("format", "date-time");
    } else if (type.isEnum()) {
      prop.put("type", "string");
      ArrayNode enumValues = prop.putArray("enum");
      for (Object constant : type.getEnumConstants()) {
        enumValues.add(constant.toString());
      }
    } else {
      prop.put("type", "string");
    }
  }
}
