package com.aytmatech.querier.ai.dispatch;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.Condition;
import com.aytmatech.querier.Select;
import com.aytmatech.querier.ai.catalog.QuerierParam;
import com.aytmatech.querier.ai.catalog.QuerierTool;
import com.aytmatech.querier.ai.catalog.QueryCatalog;
import com.aytmatech.querier.ai.catalog.ToolParameterValidator;
import com.aytmatech.querier.annotation.Table;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class QueryDispatcherTest {

  @Table("orders")
  static class Order {
    public String getName() {
      return null;
    }

    public int getId() {
      return 0;
    }

    public LocalDate getOrderDate() {
      return null;
    }

    public BigDecimal getTotal() {
      return BigDecimal.ONE;
    }

    public boolean cancel() {
      return false;
    }
  }

  static class TestCatalogMethods {

    @QuerierTool(description = "Get items with a limit and optional date")
    public Select getItems(
        @QuerierParam(description = "Max items") int limit,
        @QuerierParam(description = "Start date") LocalDate from,
        @QuerierParam(description = "Optional filter", required = false) Optional<String> filter) {
      if (filter.isPresent()) {
        return Select.builder()
            .select(Order::getName)
            .select(Order::getId)
            .from(Order.class)
            .where(
                Condition.or(
                    Condition.gte(Order::getOrderDate, from),
                    Condition.eq(Order::getName, filter.get())))
            .limit(limit)
            .build();
      }
      return Select.builder()
          .select(Order::getName)
          .select(Order::getId)
          .from(Order.class)
          .where(Condition.gte(Order::getOrderDate, from))
          .limit(limit)
          .build();
    }

    @QuerierTool(description = "Simple boolean tool")
    public Select boolTool(@QuerierParam(description = "flag") boolean active) {
      return Select.builder()
          .select(Order::getName)
          .select(Order::getId)
          .from(Order.class)
          .where(Condition.eq(Order::cancel, !active))
          .build();
    }
  }

  private QueryCatalog catalog;

  @BeforeEach
  void setUp() {
    catalog =
        QueryCatalog.builder()
            .tools(new TestCatalogMethods())
            .validator(
                "getItems",
                "limit",
                ToolParameterValidator.of(
                    n -> (int) n >= 1 && (int) n <= 100, "limit must be 1-100"))
            .build();
  }

  @Test
  void dispatchesSuccessfullyWithValidArgs() {
    String json =
        "{\"tool\":\"getItems\",\"arguments\":{\"limit\":10,\"from\":\"2024-01-01\"},\"no_match\":false,\"note\":null}";
    DispatchResult result = QueryDispatcher.fromLlmResponse(json, "test", catalog);
    assertTrue(result.isValid(), result.issues().toString());
    assertTrue(result.query().isPresent());
    assertEquals("getItems", result.toolName().orElse(null));
  }

  @Test
  void returnsIssueOnNoMatch() {
    String json =
        "{\"tool\":null,\"arguments\":{},\"no_match\":true,\"note\":\"no matching tool\"}";
    DispatchResult result = QueryDispatcher.fromLlmResponse(json, "test", catalog);
    assertFalse(result.isValid());
    assertTrue(result.interpretationNote().isPresent());
    assertTrue(result.issues().get(0).contains("No matching tool"));
  }

  @Test
  void returnsIssueOnUnknownTool() {
    String json =
        "{\"tool\":\"unknownTool\",\"arguments\":{\"limit\":5},\"no_match\":false,\"note\":null}";
    DispatchResult result = QueryDispatcher.fromLlmResponse(json, "test", catalog);
    assertFalse(result.isValid());
    assertTrue(result.issues().get(0).contains("not found in catalog"));
  }

  @Test
  void returnsIssueOnMissingRequiredParam() {
    String json = "{\"tool\":\"getItems\",\"arguments\":{},\"no_match\":false,\"note\":null}";
    DispatchResult result = QueryDispatcher.fromLlmResponse(json, "test", catalog);
    assertFalse(result.isValid());
    assertTrue(result.issues().stream().anyMatch(i -> i.contains("limit")));
  }

  @Test
  void validatorRejectionProducesIssue() {
    String json =
        "{\"tool\":\"getItems\",\"arguments\":{\"limit\":999,\"from\":\"2024-01-01\"},\"no_match\":false,\"note\":null}";
    DispatchResult result = QueryDispatcher.fromLlmResponse(json, "test", catalog);
    assertFalse(result.isValid());
    assertTrue(result.issues().stream().anyMatch(i -> i.contains("limit must be 1-100")));
  }

  @Test
  void optionalParamAbsentSucceeds() {
    String json =
        "{\"tool\":\"getItems\",\"arguments\":{\"limit\":5,\"from\":\"2024-01-01\"},\"no_match\":false,\"note\":null}";
    DispatchResult result = QueryDispatcher.fromLlmResponse(json, "test", catalog);
    assertTrue(result.isValid(), result.issues().toString());
  }

  @Test
  void booleanArgCoercion() {
    DispatchResult result =
        QueryDispatcher.invokeWithArgs("boolTool", Map.of("active", true), catalog);
    assertTrue(result.isValid(), result.issues().toString());
  }

  @Test
  void invalidJsonReturnsIssue() {
    DispatchResult result = QueryDispatcher.fromLlmResponse("not valid json", "test", catalog);
    assertFalse(result.isValid());
    assertTrue(result.issues().get(0).contains("parse"));
  }

  @Test
  void emptyJsonStringReturnsIssue() {
    DispatchResult result = QueryDispatcher.fromLlmResponse("", "test", catalog);
    assertFalse(result.isValid());
  }

  // ── coerceToType unit tests ──────────────────────────────────────────────

  @Test
  void coercesLocalDate() {
    Object result = QueryDispatcher.coerceToType("2024-06-15", LocalDate.class);
    assertEquals(LocalDate.of(2024, 6, 15), result);
  }

  @Test
  void coercesIntegerFromJsonNumber() {
    Object result = QueryDispatcher.coerceToType(42L, int.class);
    assertEquals(42, result);
  }

  @Test
  void coercesStringToInteger() {
    Object result = QueryDispatcher.coerceToType("7", Integer.class);
    assertEquals(7, result);
  }

  @Test
  void invalidDateThrows() {
    assertThrows(
        IllegalArgumentException.class,
        () -> QueryDispatcher.coerceToType("not-a-date", LocalDate.class));
  }
}
