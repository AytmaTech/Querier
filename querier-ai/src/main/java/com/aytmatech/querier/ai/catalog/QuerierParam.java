package com.aytmatech.querier.ai.catalog;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Describes a parameter of a {@link QuerierTool}-annotated method for the LLM.
 *
 * <p>When omitted, the parameter's Java type is still included in the tool schema; only the
 * description will be absent. It is strongly recommended to annotate every parameter.
 *
 * <p>Example:
 *
 * <pre>{@code
 * @QuerierTool(description = "Orders placed within a date range")
 * public Select ordersByDateRange(
 *     @QuerierParam(description = "Start date, ISO-8601 format e.g. 2024-01-01") LocalDate from,
 *     @QuerierParam(description = "End date, ISO-8601 format e.g. 2024-12-31")   LocalDate to,
 *     @QuerierParam(description = "Max rows to return", required = false)
 *         Optional<Integer> limit
 * ) { ... }
 * }</pre>
 */
@Target(ElementType.PARAMETER)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface QuerierParam {

  /**
   * Description sent to the LLM. Include format hints (e.g., {@code "ISO-8601 date"}), valid
   * ranges, and business meaning. The richer this description, the more reliably the LLM supplies
   * correct argument values.
   *
   * @return the parameter description
   */
  String description() default "";

  /**
   * Whether the LLM must supply this parameter. Defaults to {@code true}.
   *
   * <p>Parameters typed as {@link java.util.Optional} are automatically treated as not required
   * regardless of this flag.
   *
   * @return whether the parameter is required
   */
  boolean required() default true;
}
