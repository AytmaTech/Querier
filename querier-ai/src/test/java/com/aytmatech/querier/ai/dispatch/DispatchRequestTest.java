package com.aytmatech.querier.ai.dispatch;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.Select;
import com.aytmatech.querier.ai.catalog.QuerierTool;
import com.aytmatech.querier.ai.catalog.QueryCatalog;
import com.aytmatech.querier.annotation.Table;
import java.math.BigDecimal;
import java.time.LocalDate;
import org.junit.jupiter.api.Test;

class DispatchRequestTest {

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
  }

  static class MinimalCatalog {
    @QuerierTool(description = "A tool")
    public Select tool() {
      return Select.builder().select(Order::getName).select(Order::getId).from(Order.class).build();
    }
  }

  private static final QueryCatalog CATALOG =
      QueryCatalog.builder().tools(new MinimalCatalog()).build();

  @Test
  void buildsWithRequiredFields() {
    DispatchRequest req = DispatchRequest.builder().prompt("test").catalog(CATALOG).build();
    assertEquals("test", req.prompt());
    assertSame(CATALOG, req.catalog());
    assertNull(req.temperature());
    assertNull(req.model());
    assertNull(req.maxTokens());
  }

  @Test
  void buildsWithAllOptionalFields() {
    DispatchRequest req =
        DispatchRequest.builder()
            .prompt("p")
            .catalog(CATALOG)
            .temperature(0.5)
            .model("gpt-4")
            .maxTokens(500)
            .build();
    assertEquals(0.5, req.temperature());
    assertEquals("gpt-4", req.model());
    assertEquals(500, req.maxTokens());
  }

  @Test
  void throwsWhenPromptIsNull() {
    assertThrows(
        NullPointerException.class, () -> DispatchRequest.builder().catalog(CATALOG).build());
  }

  @Test
  void throwsWhenCatalogIsNull() {
    assertThrows(NullPointerException.class, () -> DispatchRequest.builder().prompt("p").build());
  }
}
