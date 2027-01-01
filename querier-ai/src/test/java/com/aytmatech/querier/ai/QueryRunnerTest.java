package com.aytmatech.querier.ai;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.QueryRunner;
import com.aytmatech.querier.Select;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class QueryRunnerTest {

  @Test
  void lambdaImplementationCompiles() {
    QueryRunner runner = select -> List.of(Map.of("id", 1));
    assertNotNull(runner);
  }

  @Test
  void runReturnsProvidedRows() {
    List<Map<String, Object>> rows = List.of(Map.of("name", "Alice"), Map.of("name", "Bob"));
    QueryRunner runner = select -> rows;
    List<Map<String, Object>> result = runner.run(Select.builder().build());
    assertEquals(2, result.size());
    assertEquals("Alice", result.get(0).get("name"));
  }

  @Test
  void runCanReturnEmptyList() {
    QueryRunner runner = select -> List.of();
    List<Map<String, Object>> result = runner.run(Select.builder().build());
    assertTrue(result.isEmpty());
  }
}
