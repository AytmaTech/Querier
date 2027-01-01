package com.aytmatech.querier.ai.agent;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.Condition;
import com.aytmatech.querier.Select;
import com.aytmatech.querier.ai.AiCapabilities;
import com.aytmatech.querier.ai.AiClient;
import com.aytmatech.querier.ai.AiRequest;
import com.aytmatech.querier.ai.AiResponse;
import com.aytmatech.querier.ai.catalog.QuerierParam;
import com.aytmatech.querier.ai.catalog.QuerierTool;
import com.aytmatech.querier.ai.catalog.QueryCatalog;
import com.aytmatech.querier.ai.error.AiErrorCategory;
import com.aytmatech.querier.ai.error.AiException;
import com.aytmatech.querier.ai.retry.RetryPolicy;
import com.aytmatech.querier.annotation.Table;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

class AgentLoopTest {

  @Table("customers")
  static class Customer {
    public String getName() {
      return null;
    }

    public int getId() {
      return 0;
    }
  }

  @Table("orders")
  static class Order {
    public int getId() {
      return 0;
    }

    public int getCustomerId() {
      return 0;
    }
  }

  // ── Stub AiClient — accepts pre-built AiResponse objects ─────────────────

  static class StubAiClient implements AiClient {

    private final Deque<AiResponse> responses;

    StubAiClient(AiResponse... responses) {
      this.responses = new ArrayDeque<>(List.of(responses));
    }

    /** Builds a native tool-call response: one tool call per response object. */
    static AiResponse toolCall(String id, String name, Map<String, Object> args) {
      return AiResponse.builder().toolCall(id, name, args).build();
    }

    /** Builds a final plain-text answer response (finish_reason: stop). */
    static AiResponse answer(String text) {
      return AiResponse.builder().text(text).build();
    }

    /** Builds an empty response (null text, no tool calls) — simulates a blank LLM reply. */
    static AiResponse empty() {
      return AiResponse.builder().build();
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

  // ── Sample catalog ────────────────────────────────────────────────────────

  public static class AgentCatalog {

    @QuerierTool(description = "Get top customers")
    public Select topCustomers(@QuerierParam(description = "Max results") int limit) {
      return Select.builder().select(Customer::getName).from(Customer.class).limit(limit).build();
    }

    @QuerierTool(description = "Get orders for a customer")
    public Select customerOrders(
        @QuerierParam(description = "Customer ID") int customerId,
        @QuerierParam(description = "Max orders") int limit) {
      return Select.builder()
          .select(Order::getId)
          .from(Order.class)
          .where(Condition.eq(Order::getCustomerId, customerId))
          .limit(limit)
          .build();
    }
  }

  private static final QueryCatalog CATALOG =
      QueryCatalog.builder().tools(new AgentCatalog()).build();

  private static final List<Map<String, Object>> CUSTOMER_ROWS =
      List.of(Map.of("name", "Acme", "id", 1), Map.of("name", "Globex", "id", 2));

  private static final List<Map<String, Object>> ORDER_ROWS =
      List.of(Map.of("order_id", 10, "total", 500));

  // ── Tests ─────────────────────────────────────────────────────────────────

  @Test
  void singleToolCallFollowedByAnswer() {
    StubAiClient client =
        new StubAiClient(
            // Turn 1: LLM calls topCustomers with limit=5 (native tool call)
            StubAiClient.toolCall("call_1", "topCustomers", Map.of("limit", 5)),
            // Turn 2: LLM gives a plain-text final answer
            StubAiClient.answer("Top customers are Acme and Globex."));

    AgentRequest request =
        AgentRequest.builder()
            .prompt("Who are the top customers?")
            .catalog(CATALOG)
            .runner(select -> CUSTOMER_ROWS)
            .maxTurns(5)
            .build();

    AgentLoop loop = new AgentLoop(client, RetryPolicy.disabled());
    AgentResult result = loop.run(request);

    assertTrue(result.isValid(), result.issues().toString());
    assertEquals("Top customers are Acme and Globex.", result.answer().orElseThrow());
    assertEquals(1, result.turns().size());
    assertEquals("topCustomers", result.turns().get(0).toolName());
    assertEquals(2, result.turns().get(0).rows().size());
  }

  @Test
  void twoToolCallsFollowedByAnswer() {
    StubAiClient client =
        new StubAiClient(
            StubAiClient.toolCall("call_1", "topCustomers", Map.of("limit", 1)),
            StubAiClient.toolCall("call_2", "customerOrders", Map.of("customerId", 1, "limit", 3)),
            StubAiClient.answer("Acme had 1 recent order."));

    AgentRequest request =
        AgentRequest.builder()
            .prompt("Top customer and their recent orders?")
            .catalog(CATALOG)
            .runner(
                select -> {
                  String sql = select.toSqlAndParams().sql();
                  return sql.contains("customers") ? CUSTOMER_ROWS : ORDER_ROWS;
                })
            .maxTurns(5)
            .build();

    AgentLoop loop = new AgentLoop(client, RetryPolicy.disabled());
    AgentResult result = loop.run(request);

    assertTrue(result.isValid(), result.issues().toString());
    assertEquals(2, result.turns().size());
    assertEquals("topCustomers", result.turns().get(0).toolName());
    assertEquals("customerOrders", result.turns().get(1).toolName());
  }

  @Test
  void maxTurnsLimitProducesIssue() {
    // Every response is a tool call — the agent never gives a final answer
    StubAiClient client =
        new StubAiClient(
            StubAiClient.toolCall("call_1", "topCustomers", Map.of("limit", 1)),
            StubAiClient.toolCall("call_2", "topCustomers", Map.of("limit", 2)),
            StubAiClient.toolCall("call_3", "topCustomers", Map.of("limit", 3)));

    AgentRequest request =
        AgentRequest.builder()
            .prompt("loop forever")
            .catalog(CATALOG)
            .runner(select -> CUSTOMER_ROWS)
            .maxTurns(2)
            .build();

    AgentLoop loop = new AgentLoop(client, RetryPolicy.disabled());
    AgentResult result = loop.run(request);

    assertFalse(result.isValid());
    assertTrue(result.issues().get(0).contains("maxTurns"));
  }

  @Test
  void unknownToolProducesIssueWithNoRetry() {
    // LLM calls a tool that does not exist in the catalog
    StubAiClient client =
        new StubAiClient(StubAiClient.toolCall("call_1", "nonExistentTool", Map.of()));

    AgentRequest request =
        AgentRequest.builder()
            .prompt("test")
            .catalog(CATALOG)
            .runner(select -> List.of())
            .maxTurns(3)
            .build();

    AgentLoop loop = new AgentLoop(client, RetryPolicy.disabled());
    AgentResult result = loop.run(request);

    assertFalse(result.isValid());
    assertTrue(result.issues().stream().anyMatch(i -> i.contains("not found in catalog")));
  }

  @Test
  void unknownToolWithRetryPolicyContinuesLoop() {
    // Turn 1: LLM calls a bad tool. The error is injected as a tool result.
    // Turn 2: LLM recovers and gives a plain-text final answer.
    StubAiClient client =
        new StubAiClient(
            StubAiClient.toolCall("call_1", "badTool", Map.of()),
            StubAiClient.answer("Corrected answer."));

    AgentRequest request =
        AgentRequest.builder()
            .prompt("test")
            .catalog(CATALOG)
            .runner(select -> List.of())
            .maxTurns(3)
            .build();

    AgentLoop loop = new AgentLoop(client, RetryPolicy.ofMaxAttempts(1));
    AgentResult result = loop.run(request);

    assertTrue(result.isValid(), result.issues().toString());
    assertEquals("Corrected answer.", result.answer().orElseThrow());
  }

  @Test
  void emptyResponseProducesIssue() {
    // An empty response (null text, no tool calls) should produce an issue.
    StubAiClient client = new StubAiClient(StubAiClient.empty());

    AgentRequest request =
        AgentRequest.builder()
            .prompt("test")
            .catalog(CATALOG)
            .runner(select -> List.of())
            .maxTurns(3)
            .build();

    AgentLoop loop = new AgentLoop(client, RetryPolicy.disabled());
    AgentResult result = loop.run(request);

    assertFalse(result.isValid());
    assertTrue(result.issues().get(0).contains("empty response"));
  }

  @Test
  void directAnswerOnFirstTurn() {
    // LLM responds with a plain-text answer immediately — no tool calls needed.
    StubAiClient client = new StubAiClient(StubAiClient.answer("I already know the answer."));

    AgentRequest request =
        AgentRequest.builder()
            .prompt("simple question")
            .catalog(CATALOG)
            .runner(select -> List.of())
            .build();

    AgentLoop loop = new AgentLoop(client, RetryPolicy.disabled());
    AgentResult result = loop.run(request);

    assertTrue(result.isValid());
    assertEquals("I already know the answer.", result.answer().orElseThrow());
    assertTrue(result.turns().isEmpty()); // no tool calls were made
  }

  @Test
  void queryRunnerExceptionProducesIssue() {
    StubAiClient client =
        new StubAiClient(StubAiClient.toolCall("call_1", "topCustomers", Map.of("limit", 5)));

    AgentRequest request =
        AgentRequest.builder()
            .prompt("test")
            .catalog(CATALOG)
            .runner(
                select -> {
                  throw new RuntimeException("DB connection failed");
                })
            .maxTurns(3)
            .build();

    AgentLoop loop = new AgentLoop(client, RetryPolicy.disabled());
    AgentResult result = loop.run(request);

    assertFalse(result.isValid());
    assertTrue(result.issues().stream().anyMatch(i -> i.contains("DB connection failed")));
  }
}
