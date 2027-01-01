package com.aytmatech.querier.ai.graph;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.Select;
import com.aytmatech.querier.ai.catalog.QuerierTool;
import com.aytmatech.querier.ai.catalog.QueryCatalog;
import com.aytmatech.querier.annotation.Table;
import java.util.List;
import org.junit.jupiter.api.Test;

class AgentGraphRequestTest {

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

  private static final AgentGraph GRAPH =
      AgentGraph.linear(
          LeafAgentNode.of(
              "n", "d", QueryCatalog.builder().tools(new MinCatalog()).build(), s -> List.of()));

  @Test
  void buildsWithDefaults() {
    AgentGraphRequest req = AgentGraphRequest.builder().prompt("p").graph(GRAPH).build();
    assertEquals("p", req.prompt());
    assertSame(GRAPH, req.graph());
    assertTrue(req.context().isEmpty());
    assertEquals(50, req.maxTotalAgentTurns());
    assertTrue(req.failFast());
    assertNull(req.sessionId());
    assertNull(req.memoryStore());
    assertNotNull(req.listener()); // no-op
  }

  @Test
  void buildsWithAllOptions() {
    AgentGraphRequest req =
        AgentGraphRequest.builder()
            .prompt("q")
            .graph(GRAPH)
            .maxTotalAgentTurns(20)
            .failFast(false)
            .model("gpt-4")
            .temperature(0.5)
            .maxTokens(2048)
            .build();
    assertEquals(20, req.maxTotalAgentTurns());
    assertFalse(req.failFast());
    assertEquals("gpt-4", req.model());
    assertEquals(0.5, req.temperature());
    assertEquals(2048, req.maxTokens());
  }

  @Test
  void maxTotalAgentTurnsMustBePositive() {
    assertThrows(
        IllegalArgumentException.class,
        () -> AgentGraphRequest.builder().prompt("p").graph(GRAPH).maxTotalAgentTurns(0).build());
  }

  @Test
  void nullPromptThrows() {
    assertThrows(
        NullPointerException.class, () -> AgentGraphRequest.builder().graph(GRAPH).build());
  }

  @Test
  void nullGraphThrows() {
    assertThrows(NullPointerException.class, () -> AgentGraphRequest.builder().prompt("p").build());
  }
}
