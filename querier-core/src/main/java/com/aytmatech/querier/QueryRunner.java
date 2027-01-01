package com.aytmatech.querier;

import java.util.List;
import java.util.Map;

/**
 * Functional interface for executing a {@link Select} query and returning the results as a list of
 * row maps.
 *
 * <p>This interface is the execution contract used by both {@code querier-ui} dashboard rendering
 * and {@code querier-ai} agent query execution. Implementations supply the actual database
 * connectivity (JDBC, JPA, R2DBC, etc.).
 *
 * <p>Example with Spring JDBC:
 *
 * <pre>{@code
 * QueryRunner runner = select -> jdbcTemplate.queryForList(select.toSql(), select.params());
 * }</pre>
 */
@FunctionalInterface
public interface QueryRunner {

  /**
   * Executes the given query and returns all result rows as an ordered list of column-name → value
   * maps.
   *
   * @param select the compiled query to execute; never {@code null}
   * @return result rows; never {@code null}, may be empty
   */
  List<Map<String, Object>> run(Select select);
}
