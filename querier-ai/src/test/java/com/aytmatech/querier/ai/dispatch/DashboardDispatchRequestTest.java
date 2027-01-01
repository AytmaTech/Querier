package com.aytmatech.querier.ai.dispatch;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.Aggregate;
import com.aytmatech.querier.Select;
import com.aytmatech.querier.ai.catalog.QuerierTool;
import com.aytmatech.querier.ai.catalog.QueryCatalog;
import com.aytmatech.querier.annotation.Table;
import java.math.BigDecimal;
import java.time.LocalDate;
import org.junit.jupiter.api.Test;

class DashboardDispatchRequestTest {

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

  static class WidgetCatalog {
    @QuerierTool(description = "Revenue chart")
    public Select revenue() {
      return Select.builder()
          .select(Aggregate.sum(Order::getTotal))
          .from(Order.class)
          .groupBy(Order::getTotal)
          .build();
    }
  }

  private static final QueryCatalog CATALOG =
      QueryCatalog.builder().tools(new WidgetCatalog()).build();

  @Test
  void buildsWithRequiredFields() {
    DashboardDispatchRequest req =
        DashboardDispatchRequest.builder().prompt("Sales overview").catalog(CATALOG).build();
    assertEquals("Sales overview", req.prompt());
    assertSame(CATALOG, req.catalog());
    assertNull(req.temperature());
    assertNull(req.model());
    assertNull(req.maxTokens());
  }

  @Test
  void buildsWithAllOptionalFields() {
    DashboardDispatchRequest req =
        DashboardDispatchRequest.builder()
            .prompt("p")
            .catalog(CATALOG)
            .temperature(0.2)
            .model("claude-3")
            .maxTokens(1024)
            .build();
    assertEquals(0.2, req.temperature());
    assertEquals("claude-3", req.model());
    assertEquals(1024, req.maxTokens());
  }

  @Test
  void throwsWhenPromptIsNull() {
    assertThrows(
        NullPointerException.class,
        () -> DashboardDispatchRequest.builder().catalog(CATALOG).build());
  }

  @Test
  void throwsWhenCatalogIsNull() {
    assertThrows(
        NullPointerException.class, () -> DashboardDispatchRequest.builder().prompt("p").build());
  }
}
