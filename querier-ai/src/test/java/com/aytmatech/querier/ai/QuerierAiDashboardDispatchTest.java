package com.aytmatech.querier.ai;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.Aggregate;
import com.aytmatech.querier.Condition;
import com.aytmatech.querier.OrderBy;
import com.aytmatech.querier.Select;
import com.aytmatech.querier.ai.catalog.QuerierParam;
import com.aytmatech.querier.ai.catalog.QuerierTool;
import com.aytmatech.querier.ai.catalog.QueryCatalog;
import com.aytmatech.querier.ai.dispatch.DashboardDispatchRequest;
import com.aytmatech.querier.ai.dispatch.DashboardDispatchResult;
import com.aytmatech.querier.ai.error.AiErrorCategory;
import com.aytmatech.querier.ai.error.AiException;
import com.aytmatech.querier.ai.retry.RetryPolicy;
import com.aytmatech.querier.annotation.Table;
import java.math.BigDecimal;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class QuerierAiDashboardDispatchTest {

  @Table("orders")
  static class Order {
    public String getName() {
      return null;
    }

    public int getId() {
      return 0;
    }

    public int getOrderYear() {
      return 0;
    }

    public int getOrderMonth() {
      return 0;
    }

    public int getUnits() {
      return 0;
    }

    public BigDecimal getTotal() {
      return BigDecimal.ONE;
    }
  }

  static class StubAiClient implements AiClient {
    private final Deque<String> responses;

    StubAiClient(String... responses) {
      this.responses = new ArrayDeque<>(List.of(responses));
    }

    @Override
    public AiResponse send(AiRequest request) throws AiException {
      if (responses.isEmpty())
        throw new AiException(AiErrorCategory.PROVIDER_ERROR, "No more stub responses");
      String json = responses.poll();
      return AiResponse.builder().text(json).structuredContent(json).build();
    }

    @Override
    public CompletableFuture<AiResponse> sendAsync(AiRequest request) throws AiException {
      if (responses.isEmpty())
        throw new AiException(AiErrorCategory.PROVIDER_ERROR, "No more stub responses");
      String json = responses.poll();
      return CompletableFuture.completedFuture(
          AiResponse.builder().text(json).structuredContent(json).build());
    }

    @Override
    public AiCapabilities capabilities() {
      return AiCapabilities.defaults();
    }
  }

  public static class DashboardCatalog {
    @QuerierTool(description = "Monthly revenue bar chart data")
    public Select revenueByMonth(@QuerierParam(description = "Year as 4 digits") int year) {
      return Select.builder()
          .select(Order::getOrderMonth)
          .select(Aggregate.sum(Order::getTotal))
          .from(Order.class)
          .where(Condition.gte(Order::getOrderYear, year))
          .groupBy(Order::getOrderMonth)
          .build();
    }

    @QuerierTool(description = "Top N products by units sold")
    public Select topProducts(@QuerierParam(description = "Max products") int limit) {
      return Select.builder()
          .select(Order::getName)
          .select(Order::getUnits)
          .from(Order.class)
          .orderBy(OrderBy.desc(Order::getUnits))
          .limit(limit)
          .build();
    }
  }

  private static final String VALID_DASHBOARD_JSON =
      "{"
          + "\"title\":\"Sales Overview\","
          + "\"layout\":\"GRID_2_COLS\","
          + "\"no_match\":false,"
          + "\"note\":null,"
          + "\"widgets\":["
          + "  {"
          + "    \"tool\":\"revenueByMonth\","
          + "    \"arguments\":{\"year\":2024},"
          + "    \"title\":\"Revenue by Month\","
          + "    \"chartType\":\"BAR\","
          + "    \"labelColumn\":\"month\","
          + "    \"datasets\":[{\"column\":\"revenue\",\"label\":\"Revenue\"}]"
          + "  },"
          + "  {"
          + "    \"tool\":\"topProducts\","
          + "    \"arguments\":{\"limit\":5},"
          + "    \"title\":\"Top Products\","
          + "    \"chartType\":\"PIE\","
          + "    \"labelColumn\":\"name\","
          + "    \"datasets\":[{\"column\":\"units\",\"label\":\"Units Sold\"}]"
          + "  }"
          + "]"
          + "}";

  private QueryCatalog catalog;
  private QuerierAi querierAi;

  @BeforeEach
  void setUp() {
    catalog = QueryCatalog.builder().tools(new DashboardCatalog()).build();
  }

  @Test
  void successfulDashboardDispatchReturnsDashboard() {
    querierAi = QuerierAi.builder().client(new StubAiClient(VALID_DASHBOARD_JSON)).build();

    DashboardDispatchResult result =
        querierAi.dashboard(
            DashboardDispatchRequest.builder()
                .prompt("Sales overview dashboard")
                .catalog(catalog)
                .build());

    assertTrue(result.isValid(), result.issues().toString());
    assertTrue(result.dashboard().isPresent());
    assertEquals("Sales Overview", result.dashboard().get().getTitle());
    assertEquals(2, result.dashboard().get().getWidgets().size());
    assertEquals("Revenue by Month", result.dashboard().get().getWidgets().get(0).getTitle());
    assertEquals("Top Products", result.dashboard().get().getWidgets().get(1).getTitle());
  }

  @Test
  void noMatchResponseReturnsInvalidResult() {
    String noMatchJson =
        "{\"title\":\"\",\"layout\":\"GRID_2_COLS\",\"no_match\":true,"
            + "\"note\":\"no suitable tools\",\"widgets\":[]}";

    querierAi = QuerierAi.builder().client(new StubAiClient(noMatchJson)).build();

    DashboardDispatchResult result =
        querierAi.dashboard(
            DashboardDispatchRequest.builder()
                .prompt("something unrelated")
                .catalog(catalog)
                .build());

    assertFalse(result.isValid());
    assertTrue(result.interpretationNote().isPresent());
    assertTrue(result.issues().get(0).contains("no suitable tools"));
  }

  @Test
  void unknownWidgetToolProducesIssue() {
    String badToolJson =
        "{"
            + "\"title\":\"Bad\",\"layout\":\"GRID_2_COLS\",\"no_match\":false,\"note\":null,"
            + "\"widgets\":[{"
            + "  \"tool\":\"nonExistentTool\","
            + "  \"arguments\":{},"
            + "  \"title\":\"Widget\","
            + "  \"chartType\":\"BAR\","
            + "  \"labelColumn\":\"x\","
            + "  \"datasets\":[{\"column\":\"y\",\"label\":\"Y\"}]"
            + "}]}";

    querierAi = QuerierAi.builder().client(new StubAiClient(badToolJson)).build();

    DashboardDispatchResult result =
        querierAi.dashboard(
            DashboardDispatchRequest.builder().prompt("test").catalog(catalog).build());

    assertFalse(result.isValid());
    assertTrue(result.issues().stream().anyMatch(i -> i.contains("not found in catalog")));
  }

  @Test
  void retryOnWidgetFailure() {
    // First response has bad tool; second is fully valid
    String badToolJson =
        "{"
            + "\"title\":\"Bad\",\"layout\":\"GRID_2_COLS\",\"no_match\":false,\"note\":null,"
            + "\"widgets\":[{"
            + "  \"tool\":\"badTool\","
            + "  \"arguments\":{},"
            + "  \"title\":\"W\","
            + "  \"chartType\":\"BAR\","
            + "  \"labelColumn\":\"x\","
            + "  \"datasets\":[{\"column\":\"y\",\"label\":\"Y\"}]"
            + "}]}";

    querierAi =
        QuerierAi.builder()
            .client(new StubAiClient(badToolJson, VALID_DASHBOARD_JSON))
            .retryPolicy(RetryPolicy.ofMaxAttempts(1))
            .build();

    DashboardDispatchResult result =
        querierAi.dashboard(
            DashboardDispatchRequest.builder().prompt("Sales overview").catalog(catalog).build());

    assertTrue(result.isValid(), result.issues().toString());
    assertEquals(2, result.dashboard().get().getWidgets().size());
  }

  @Test
  void unknownChartTypeFallsBackToBar() {
    String unknownChartJson =
        "{"
            + "\"title\":\"T\",\"layout\":\"GRID_2_COLS\",\"no_match\":false,\"note\":null,"
            + "\"widgets\":[{"
            + "  \"tool\":\"revenueByMonth\","
            + "  \"arguments\":{\"year\":2024},"
            + "  \"title\":\"Revenue\","
            + "  \"chartType\":\"UNKNOWN_TYPE\","
            + "  \"labelColumn\":\"month\","
            + "  \"datasets\":[{\"column\":\"revenue\",\"label\":\"Revenue\"}]"
            + "}]}";

    querierAi = QuerierAi.builder().client(new StubAiClient(unknownChartJson)).build();

    DashboardDispatchResult result =
        querierAi.dashboard(
            DashboardDispatchRequest.builder().prompt("test").catalog(catalog).build());

    assertTrue(result.isValid(), result.issues().toString());
  }

  @Test
  void nullRequestThrows() {
    querierAi = QuerierAi.builder().client(new StubAiClient()).build();
    assertThrows(
        NullPointerException.class, () -> querierAi.dashboard((DashboardDispatchRequest) null));
  }
}
