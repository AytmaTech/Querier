package com.aytmatech.querier.ai.catalog;

import java.util.Optional;
import java.util.function.Predicate;

/**
 * Developer-supplied validator for a single tool parameter value.
 *
 * <p>Returns an empty {@link Optional} when the value is valid, or an {@link Optional} containing a
 * human-readable error message when it is not. The error message is returned to the LLM in a
 * correction request so it can supply a valid value.
 *
 * <p>Validators are attached to a specific tool parameter at {@link QueryCatalog} build time — not
 * in annotations — keeping validation logic in developer code where it is fully testable.
 *
 * <p>Example:
 *
 * <pre>{@code
 * QueryCatalog catalog = QueryCatalog.builder()
 *     .tools(new SalesQueries())
 *     .validator("topCustomers", "limit",
 *         ToolParameterValidator.of(n -> (int) n >= 1 && (int) n <= 100,
 *                                   "limit must be between 1 and 100"))
 *     .build();
 * }</pre>
 */
@FunctionalInterface
public interface ToolParameterValidator<T> {

  /**
   * Validates a parameter value.
   *
   * @param value the coerced parameter value; never {@code null} (absent optionals are not
   *     validated)
   * @return empty if the value is valid; an error message string if it is not
   */
  Optional<String> validate(T value);

  /**
   * Convenience factory that wraps a predicate and a fixed error message.
   *
   * @param test predicate that returns {@code true} for valid values
   * @param errorMessage message returned to the LLM when validation fails
   * @param <T> parameter value type
   * @return a validator that returns the error message when {@code test} returns {@code false}
   */
  static <T> ToolParameterValidator<T> of(Predicate<T> test, String errorMessage) {
    return value -> test.test(value) ? Optional.empty() : Optional.of(errorMessage);
  }
}
