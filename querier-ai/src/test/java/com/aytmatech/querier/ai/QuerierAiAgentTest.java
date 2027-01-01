package com.aytmatech.querier.ai;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.Aggregate;
import com.aytmatech.querier.Condition;
import com.aytmatech.querier.Select;
import com.aytmatech.querier.ai.agent.AgentRequest;
import com.aytmatech.querier.ai.agent.AgentResult;
import com.aytmatech.querier.ai.catalog.QuerierParam;
import com.aytmatech.querier.ai.catalog.QuerierTool;
import com.aytmatech.querier.ai.catalog.QueryCatalog;
import com.aytmatech.querier.ai.error.AiErrorCategory;
import com.aytmatech.querier.ai.error.AiException;
import com.aytmatech.querier.ai.retry.RetryPolicy;
import com.aytmatech.querier.annotation.Table;
import java.math.BigDecimal;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

class QuerierAiAgentTest {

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

    public BigDecimal getTotal() {
      return BigDecimal.ONE;
    }
  }

  static class StubAiClient implements AiClient {
    private final Deque<AiResponse> responses;

    StubAiClient(AiResponse... responses) {
      this.responses = new ArrayDeque<>(List.of(responses));
    }

    static AiResponse toolCall(String id, String name, Map<String, Object> args) {
      return AiResponse.builder().toolCall(id, name, args).build();
    }

    static AiResponse answer(String text) {
      return AiResponse.builder().text(text).build();
    }

    @Override
    public AiResponse send(AiRequest request) throws AiException {
      if (responses.isEmpty())
        throw new AiException(AiErrorCategory.PROVIDER_ERROR, "No more stub responses");
      return responses.poll();
    }

    @Override
    public CompletableFuture<AiResponse> sendAsync(AiRequest request) throws AiException {
      if (responses.isEmpty())
        throw new AiException(AiErrorCategory.PROVIDER_ERROR, "No more stub responses");
      return CompletableFuture.completedFuture(responses.poll());
    }

    @Override
    public AiCapabilities capabilities() {
      return AiCapabilities.defaults();
    }
  }

  public static class AnalyticsCatalog {
    @QuerierTool(description = "Revenue summary")
    public Select revenueSummary(@QuerierParam(description = "Year") int year) {
      return Select.builder()
          .select(Aggregate.sum(Order::getTotal))
          .from(Order.class)
          .where(Condition.gte(Order::getOrderYear, year))
          .groupBy(Order::getTotal)
          .build();
    }

    @QuerierTool(description = "Order count")
    public Select orderCount(@QuerierParam(description = "Year") int year) {
      return Select.builder()
          .select(Aggregate.countAll())
          .from(Order.class)
          .where(Condition.gte(Order::getOrderYear, year))
          .build();
    }
  }

  private static final QueryCatalog CATALOG =
      QueryCatalog.builder().tools(new AnalyticsCatalog()).build();

  @Test
  void agentCompletesWithToolCallAndAnswer() {
    StubAiClient client =
        new StubAiClient(
            StubAiClient.toolCall("call_1", "revenueSummary", Map.of("year", 2024)),
            StubAiClient.answer("Revenue in 2024 was $500k."));

    QuerierAi ai = QuerierAi.builder().client(client).build();

    AgentResult result =
        ai.agent(
            AgentRequest.builder()
                .prompt("What was total revenue in 2024?")
                .catalog(CATALOG)
                .runner(select -> List.of(Map.of("sum", 500000)))
                .build());

    assertTrue(result.isValid(), result.issues().toString());
    assertEquals("Revenue in 2024 was $500k.", result.answer().orElseThrow());
    assertEquals(1, result.turns().size());
    assertEquals(2024, result.turns().get(0).arguments().get("year"));
  }

  @Test
  void agentWithMultipleToolCallsBuildsFullTrace() {
    StubAiClient client =
        new StubAiClient(
            StubAiClient.toolCall("call_1", "revenueSummary", Map.of("year", 2024)),
            StubAiClient.toolCall("call_2", "orderCount", Map.of("year", 2024)),
            StubAiClient.answer("Revenue was $500k across 1200 orders."));

    QuerierAi ai = QuerierAi.builder().client(client).build();

    AgentResult result =
        ai.agent(
            AgentRequest.builder()
                .prompt("Revenue and order count for 2024?")
                .catalog(CATALOG)
                .runner(select -> List.of(Map.of("v", 1)))
                .maxTurns(5)
                .build());

    assertTrue(result.isValid(), result.issues().toString());
    assertEquals(2, result.turns().size());
  }

  @Test
  void agentExceedingMaxTurnsReturnsIssue() {
    StubAiClient client =
        new StubAiClient(
            StubAiClient.toolCall("call_1", "revenueSummary", Map.of("year", 2024)),
            StubAiClient.toolCall("call_2", "revenueSummary", Map.of("year", 2023)));

    QuerierAi ai = QuerierAi.builder().client(client).build();

    AgentResult result =
        ai.agent(
            AgentRequest.builder()
                .prompt("test")
                .catalog(CATALOG)
                .runner(select -> List.of())
                .maxTurns(1)
                .build());

    assertFalse(result.isValid());
    assertTrue(result.issues().stream().anyMatch(i -> i.contains("maxTurns")));
  }

  @Test
  void nullRequestThrows() {
    QuerierAi ai = QuerierAi.builder().client(new StubAiClient()).build();
    assertThrows(NullPointerException.class, () -> ai.agent(null));
  }

  @Test
  void agentWithRetryOnBadToolCorrects() {
    StubAiClient client =
        new StubAiClient(
            StubAiClient.toolCall("call_1", "unknownTool", Map.of()),
            StubAiClient.answer("Corrected."));

    QuerierAi ai =
        QuerierAi.builder().client(client).retryPolicy(RetryPolicy.ofMaxAttempts(1)).build();

    AgentResult result =
        ai.agent(
            AgentRequest.builder()
                .prompt("test")
                .catalog(CATALOG)
                .runner(select -> List.of())
                .maxTurns(3)
                .build());

    assertTrue(result.isValid(), result.issues().toString());
    assertEquals("Corrected.", result.answer().orElseThrow());
  }
}
