package com.aytmatech.querier.ai.orchestration;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.Select;
import com.aytmatech.querier.ai.agent.AgentRequest;
import com.aytmatech.querier.ai.catalog.QuerierTool;
import com.aytmatech.querier.ai.catalog.QueryCatalog;
import com.aytmatech.querier.annotation.Table;
import java.util.List;
import org.junit.jupiter.api.Test;

class AgentRegistryTest {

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
    @QuerierTool(description = "tool")
    public Select tool() {
      return Select.builder().select(Customer::getName).from(Customer.class).build();
    }
  }

  private AgentRequest request() {
    return AgentRequest.builder()
        .prompt("p")
        .catalog(QueryCatalog.builder().tools(new MinCatalog()).build())
        .runner(s -> List.of())
        .build();
  }

  @Test
  void buildsAndResolves() {
    AgentRegistry r =
        AgentRegistry.builder()
            .register(AgentDefinition.of("sales", "Sales", request()))
            .register(AgentDefinition.of("hr", "HR", request()))
            .build();

    assertEquals(2, r.size());
    assertTrue(r.resolve("sales").isPresent());
    assertTrue(r.resolve("hr").isPresent());
    assertFalse(r.resolve("unknown").isPresent());
  }

  @Test
  void duplicateNameReplacesEarlier() {
    AgentRegistry r =
        AgentRegistry.builder()
            .register(AgentDefinition.of("agent", "V1", request()))
            .register(AgentDefinition.of("agent", "V2", request()))
            .build();

    assertEquals(1, r.size());
    assertEquals("V2", r.resolve("agent").get().description());
  }

  @Test
  void definitionsRetainsInsertionOrder() {
    AgentRegistry r =
        AgentRegistry.builder()
            .register(AgentDefinition.of("first", "F", request()))
            .register(AgentDefinition.of("second", "S", request()))
            .build();

    assertEquals("first", r.definitions().get(0).name());
    assertEquals("second", r.definitions().get(1).name());
  }

  @Test
  void emptyRegistryThrows() {
    assertThrows(IllegalStateException.class, () -> AgentRegistry.builder().build());
  }

  @Test
  void isEmptyReturnsFalseWhenNotEmpty() {
    AgentRegistry r =
        AgentRegistry.builder().register(AgentDefinition.of("a", "A", request())).build();
    assertFalse(r.isEmpty());
  }
}
