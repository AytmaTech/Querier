package com.aytmatech.querier.ai.graph;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.Select;
import com.aytmatech.querier.ai.catalog.QuerierTool;
import com.aytmatech.querier.ai.catalog.QueryCatalog;
import com.aytmatech.querier.annotation.Table;
import java.util.List;
import org.junit.jupiter.api.Test;

class LeafAgentNodeTest {

  @Table("customers")
  static class Customer {
    public String getName() {
      return null;
    }

    public int getId() {
      return 0;
    }
  }

  static class MinCatalog {
    @QuerierTool(description = "t")
    public Select tool() {
      return Select.builder().select(Customer::getName).from(Customer.class).build();
    }
  }

  private static final QueryCatalog CATALOG =
      QueryCatalog.builder().tools(new MinCatalog()).build();
  private static final com.aytmatech.querier.QueryRunner RUNNER = s -> List.of();

  @Test
  void ofFactoryProducesNodeWithDefaults() {
    LeafAgentNode n = LeafAgentNode.of("id", "desc", CATALOG, RUNNER);
    assertEquals("id", n.id());
    assertEquals("desc", n.description());
    assertTrue(n.prompt().isEmpty());
    assertEquals(10, n.maxTurns());
    assertNull(n.model());
    assertNull(n.temperature());
    assertNull(n.maxTokens());
  }

  @Test
  void builderWithAllFields() {
    LeafAgentNode n =
        LeafAgentNode.builder()
            .id("n1")
            .description("desc")
            .prompt("do something")
            .catalog(CATALOG)
            .runner(RUNNER)
            .maxTurns(5)
            .model("gpt-4")
            .temperature(0.3)
            .maxTokens(1000)
            .build();

    assertEquals("n1", n.id());
    assertEquals("do something", n.prompt().orElseThrow());
    assertEquals(5, n.maxTurns());
    assertEquals("gpt-4", n.model());
    assertEquals(0.3, n.temperature());
    assertEquals(1000, n.maxTokens());
  }

  @Test
  void rejectsNullId() {
    assertThrows(
        NullPointerException.class,
        () -> LeafAgentNode.builder().description("d").catalog(CATALOG).runner(RUNNER).build());
  }

  @Test
  void rejectsBlankId() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            LeafAgentNode.builder()
                .id("  ")
                .description("d")
                .catalog(CATALOG)
                .runner(RUNNER)
                .build());
  }

  @Test
  void rejectsNullCatalog() {
    assertThrows(
        NullPointerException.class,
        () -> LeafAgentNode.builder().id("x").description("d").runner(RUNNER).build());
  }

  @Test
  void maxTurnsMustBeAtLeastOne() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            LeafAgentNode.builder()
                .id("x")
                .description("d")
                .catalog(CATALOG)
                .runner(RUNNER)
                .maxTurns(0)
                .build());
  }
}
