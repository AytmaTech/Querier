package com.aytmatech.querier.dashboard;

import com.aytmatech.querier.Select;
import java.util.List;
import java.util.Map;

/**
 * Functional interface for executing a Querier query.
 *
 * @deprecated Since 2.1.0. Use {@link com.aytmatech.querier.QueryRunner} from {@code querier-core}
 *     instead.
 */
@Deprecated(since = "2.1.0")
public interface QueryRunner {
  /**
   * Executes the given query and returns the results as a list of maps, where each map represents a
   * row in the result set with column names as keys and corresponding values.
   *
   * @param select the query to run, represented as a Querier Select object
   * @return a list of maps, where each map represents a row in the result set with column names as
   *     keys and corresponding values
   */
  List<Map<String, Object>> run(Select select);
}
