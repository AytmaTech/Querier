package com.aytmatech.querier.ai.catalog;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.Condition;
import com.aytmatech.querier.Select;
import com.aytmatech.querier.annotation.Table;
import java.time.LocalDate;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class QueryCatalogTest {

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
  }

  // ── sample catalog class ──────────────────────────────────────────────────

  static class SampleCatalog {

    @QuerierTool(description = "Top N results by value")
    public Select topResults(
        @QuerierParam(description = "Max results, 1-50") int limit,
        @QuerierParam(description = "Start date ISO-8601") LocalDate from) {
      return Select.builder()
          .select(Order::getName)
          .select(Order::getId)
          .where(Condition.gte(Order::getOrderDate, from))
          .limit(limit)
          .build();
    }

    @QuerierTool(name = "named_tool", description = "A named tool")
    public Select namedTool(@QuerierParam(description = "An ID") int id) {
      return Select.builder().select(Order::getName).where(Condition.eq(Order::getId, id)).build();
    }
  }

  static class BadReturnTypeCatalog {
    @QuerierTool(description = "Bad return type")
    public String badMethod() {
      return "not a Select";
    }
  }

  // ── tests ─────────────────────────────────────────────────────────────────

  @Test
  void buildsSuccessfullyWithValidCatalog() {
    QueryCatalog catalog = QueryCatalog.builder().tools(new SampleCatalog()).build();
    assertEquals(2, catalog.size());
    assertFalse(catalog.isEmpty());
  }

  @Test
  void toolDefinitionsContainExpectedMetadata() {
    QueryCatalog catalog = QueryCatalog.builder().tools(new SampleCatalog()).build();
    assertTrue(catalog.toolDefinitions().stream().anyMatch(d -> d.name().equals("topResults")));
    assertTrue(catalog.toolDefinitions().stream().anyMatch(d -> d.name().equals("named_tool")));
  }

  @Test
  void resolveFindsToolByName() {
    QueryCatalog catalog = QueryCatalog.builder().tools(new SampleCatalog()).build();
    assertTrue(catalog.resolve("topResults").isPresent());
    assertTrue(catalog.resolve("named_tool").isPresent());
    assertFalse(catalog.resolve("nonexistent").isPresent());
  }

  @Test
  void annotationNameOverridesMethodName() {
    QueryCatalog catalog = QueryCatalog.builder().tools(new SampleCatalog()).build();
    assertTrue(catalog.resolve("named_tool").isPresent());
    assertFalse(catalog.resolve("namedTool").isPresent());
  }

  @Test
  void toolDefinitionJsonSchemaContainsParameters() {
    QueryCatalog catalog = QueryCatalog.builder().tools(new SampleCatalog()).build();
    Optional<ResolvedTool> tool = catalog.resolve("topResults");
    assertTrue(tool.isPresent());
    String schema = tool.get().definition().parametersJsonSchema();
    assertTrue(schema.contains("\"limit\""));
    assertTrue(schema.contains("\"from\""));
    assertTrue(schema.contains("\"integer\""));
    assertTrue(schema.contains("\"date\""));
  }

  @Test
  void throwsWhenNoToolsRegistered() {
    assertThrows(IllegalStateException.class, () -> QueryCatalog.builder().build());
  }

  @Test
  void throwsWhenToolMethodDoesNotReturnSelect() {
    assertThrows(
        IllegalArgumentException.class,
        () -> QueryCatalog.builder().tools(new BadReturnTypeCatalog()).build());
  }

  @Test
  void laterRegistrationWithSameNameReplacesPrevious() {
    class CatalogA {
      @QuerierTool(description = "Version A")
      public Select duplicate(@QuerierParam(description = "id") int id) {
        return Select.builder()
            .select(Order::getName)
            .where(Condition.eq(Order::getId, id))
            .build();
      }
    }
    class CatalogB {
      @QuerierTool(description = "Version B")
      public Select duplicate(@QuerierParam(description = "id") int id) {
        return Select.builder()
            .select(Order::getId)
            .select(Order::getName)
            .where(Condition.eq(Order::getId, id))
            .build();
      }
    }
    QueryCatalog catalog =
        QueryCatalog.builder().tools(new CatalogA()).tools(new CatalogB()).build();
    assertEquals(1, catalog.size());
    assertEquals("Version B", catalog.resolve("duplicate").get().definition().description());
  }

  @Test
  void validatorsAreStoredAndRetrievable() {
    QueryCatalog catalog =
        QueryCatalog.builder()
            .tools(new SampleCatalog())
            .validator(
                "topResults",
                "limit",
                ToolParameterValidator.of(n -> (int) n >= 1 && (int) n <= 50, "1-50 only"))
            .build();
    assertEquals(1, catalog.validatorsFor("topResults", "limit").size());
    assertEquals(0, catalog.validatorsFor("topResults", "from").size());
    assertEquals(0, catalog.validatorsFor("named_tool", "limit").size());
  }

  @Test
  void multipleValidatorsAccumulateForSameParam() {
    QueryCatalog catalog =
        QueryCatalog.builder()
            .tools(new SampleCatalog())
            .validator(
                "topResults", "limit", ToolParameterValidator.of(n -> (int) n > 0, "positive"))
            .validator(
                "topResults", "limit", ToolParameterValidator.of(n -> (int) n <= 50, "max 50"))
            .build();
    assertEquals(2, catalog.validatorsFor("topResults", "limit").size());
  }
}
