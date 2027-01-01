package com.aytmatech.querier.ai.catalog;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a method as an LLM-dispatchable query tool within a {@link QueryCatalog}.
 *
 * <p>The annotated method <strong>must</strong> return {@link com.aytmatech.querier.Select}. All
 * parameters should be annotated with {@link QuerierParam} to supply the LLM with descriptions.
 * Supported parameter types are: {@code int}/{@code Integer}, {@code long}/{@code Long}, {@code
 * double}/{@code Double}, {@code float}/{@code Float}, {@code boolean}/{@code Boolean}, {@link
 * String}, {@link java.time.LocalDate}, {@link java.time.LocalDateTime}, any {@code enum} subtype,
 * and {@link java.util.Optional} wrapping any of the above.
 *
 * <p>Example:
 *
 * <pre>{@code
 * @QuerierTool(description = "Top N customers ranked by total revenue within a date range")
 * public Select topCustomers(
 *     @QuerierParam(description = "Max results, 1–100")          int limit,
 *     @QuerierParam(description = "Range start, ISO-8601 date")  LocalDate from,
 *     @QuerierParam(description = "Range end, ISO-8601 date")    LocalDate to
 * ) {
 *     return Select.from(Customer.class)
 *         .join(Order.class, ...)
 *         .where(Order::getCreatedAt).between(from, to)
 *         .groupBy(Customer::getName)
 *         .select(Customer::getName, sum(Order::getTotal).as("revenue"))
 *         .orderBy(desc("revenue"))
 *         .limit(limit);
 * }
 * }</pre>
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface QuerierTool {

  /**
   * Tool name exposed to the LLM. Defaults to the annotated method name when left blank.
   *
   * <p>For maximum LLM compatibility use only alphanumeric characters, underscores, and hyphens —
   * for example {@code "top_customers"} or {@code "revenue-by-month"}.
   *
   * @return the tool name
   */
  String name() default "";

  /**
   * Human-readable description the LLM uses to decide when to call this tool. This is the primary
   * signal for routing — be specific about what data the query returns, what filters it supports,
   * and any important constraints.
   *
   * @return the tool description
   */
  String description();
}
