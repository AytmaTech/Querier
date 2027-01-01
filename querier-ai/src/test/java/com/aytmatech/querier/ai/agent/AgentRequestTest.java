package com.aytmatech.querier.ai.agent;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.Select;
import com.aytmatech.querier.ai.catalog.QuerierTool;
import com.aytmatech.querier.ai.catalog.QueryCatalog;
import com.aytmatech.querier.annotation.Table;
import java.util.List;
import org.junit.jupiter.api.Test;

class AgentRequestTest {

  @Table("customers")
  static class Customer {
    public String getName() {
      return null;
    }

    public int getId() {
      return 0;
    }
  }

  static class MinimalCatalog {
    @QuerierTool(description = "tool")
    public Select tool() {
      return Select.builder().select(Customer::getName).select(Customer::getId).build();
    }
  }

  private static final QueryCatalog CATALOG =
      QueryCatalog.builder().tools(new MinimalCatalog()).build();

  @Test
  void buildsWithRequiredFields() {
    AgentRequest req =
        AgentRequest.builder()
            .prompt("question")
            .catalog(CATALOG)
            .runner(select -> List.of())
            .build();
    assertEquals("question", req.prompt());
    assertSame(CATALOG, req.catalog());
    assertNotNull(req.runner());
    assertEquals(10, req.maxTurns()); // default
  }

  @Test
  void maxTurnsCanBeOverridden() {
    AgentRequest req =
        AgentRequest.builder()
            .prompt("p")
            .catalog(CATALOG)
            .runner(select -> List.of())
            .maxTurns(5)
            .build();
    assertEquals(5, req.maxTurns());
  }

  @Test
  void throwsOnInvalidMaxTurns() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            AgentRequest.builder()
                .prompt("p")
                .catalog(CATALOG)
                .runner(select -> List.of())
                .maxTurns(0)
                .build());
  }

  @Test
  void throwsWhenPromptIsNull() {
    assertThrows(
        NullPointerException.class,
        () -> AgentRequest.builder().catalog(CATALOG).runner(select -> List.of()).build());
  }

  @Test
  void throwsWhenRunnerIsNull() {
    assertThrows(
        NullPointerException.class,
        () -> AgentRequest.builder().prompt("p").catalog(CATALOG).build());
  }
}
