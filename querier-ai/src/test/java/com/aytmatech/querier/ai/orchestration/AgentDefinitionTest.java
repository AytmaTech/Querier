package com.aytmatech.querier.ai.orchestration;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.Select;
import com.aytmatech.querier.ai.agent.AgentRequest;
import com.aytmatech.querier.ai.catalog.QuerierTool;
import com.aytmatech.querier.ai.catalog.QueryCatalog;
import com.aytmatech.querier.annotation.Table;
import java.util.List;
import org.junit.jupiter.api.Test;

class AgentDefinitionTest {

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

  private static final QueryCatalog CATALOG =
      QueryCatalog.builder().tools(new MinCatalog()).build();

  private static final AgentRequest REQUEST =
      AgentRequest.builder().prompt("placeholder").catalog(CATALOG).runner(s -> List.of()).build();

  @Test
  void ofCreatesRecordCorrectly() {
    AgentDefinition def = AgentDefinition.of("sales_agent", "Sales domain", REQUEST);
    assertEquals("sales_agent", def.name());
    assertEquals("Sales domain", def.description());
    assertSame(REQUEST, def.agentRequest());
  }

  @Test
  void rejectsNullName() {
    assertThrows(NullPointerException.class, () -> AgentDefinition.of(null, "desc", REQUEST));
  }

  @Test
  void rejectsBlankName() {
    assertThrows(IllegalArgumentException.class, () -> AgentDefinition.of("  ", "desc", REQUEST));
  }

  @Test
  void rejectsBlankDescription() {
    assertThrows(IllegalArgumentException.class, () -> AgentDefinition.of("name", "", REQUEST));
  }

  @Test
  void rejectsNullRequest() {
    assertThrows(NullPointerException.class, () -> AgentDefinition.of("name", "desc", null));
  }
}
