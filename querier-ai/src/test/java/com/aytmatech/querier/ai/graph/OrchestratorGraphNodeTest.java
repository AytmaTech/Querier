package com.aytmatech.querier.ai.graph;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.Select;
import com.aytmatech.querier.ai.agent.AgentRequest;
import com.aytmatech.querier.ai.catalog.QuerierTool;
import com.aytmatech.querier.ai.catalog.QueryCatalog;
import com.aytmatech.querier.ai.orchestration.AgentDefinition;
import com.aytmatech.querier.ai.orchestration.AgentRegistry;
import com.aytmatech.querier.annotation.Table;
import java.util.List;
import org.junit.jupiter.api.Test;

class OrchestratorGraphNodeTest {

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

  private AgentRegistry registry() {
    AgentRequest req =
        AgentRequest.builder()
            .prompt("p")
            .catalog(QueryCatalog.builder().tools(new MinCatalog()).build())
            .runner(s -> List.of())
            .build();
    return AgentRegistry.builder().register(AgentDefinition.of("a", "A", req)).build();
  }

  @Test
  void ofFactoryDefaults() {
    OrchestratorGraphNode n = OrchestratorGraphNode.of("orch", "desc", registry());
    assertEquals("orch", n.id());
    assertEquals("desc", n.description());
    assertTrue(n.prompt().isEmpty());
    assertEquals(5, n.maxOrchestratorTurns());
    assertEquals(10, n.maxAgentCalls());
    assertTrue(n.allowParallel());
    assertNull(n.model());
  }

  @Test
  void builderWithAllFields() {
    OrchestratorGraphNode n =
        OrchestratorGraphNode.builder()
            .id("o1")
            .description("d")
            .prompt("specific task")
            .subAgents(registry())
            .maxOrchestratorTurns(3)
            .maxAgentCalls(5)
            .allowParallel(false)
            .model("gpt-4o")
            .temperature(0.2)
            .maxTokens(500)
            .build();

    assertEquals("specific task", n.prompt().orElseThrow());
    assertEquals(3, n.maxOrchestratorTurns());
    assertEquals(5, n.maxAgentCalls());
    assertFalse(n.allowParallel());
    assertEquals("gpt-4o", n.model());
  }

  @Test
  void rejectsNullSubAgents() {
    assertThrows(
        NullPointerException.class,
        () -> OrchestratorGraphNode.builder().id("x").description("d").build());
  }

  @Test
  void maxOrchestratorTurnsMustBeAtLeastOne() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            OrchestratorGraphNode.builder()
                .id("x")
                .description("d")
                .subAgents(registry())
                .maxOrchestratorTurns(0)
                .build());
  }
}
