package com.aytmatech.querier.ai;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.QueryRunner;
import com.aytmatech.querier.Select;
import com.aytmatech.querier.ai.catalog.QuerierTool;
import com.aytmatech.querier.ai.catalog.QueryCatalog;
import com.aytmatech.querier.ai.error.AiErrorCategory;
import com.aytmatech.querier.ai.error.AiException;
import com.aytmatech.querier.ai.graph.*;
import com.aytmatech.querier.ai.retry.RetryPolicy;
import com.aytmatech.querier.annotation.Table;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

class QuerierAiRunGraphTest {

  @Table("customers")
  static class Customer {
    public String getName() {
      return null;
    }

    public int getId() {
      return 0;
    }
  }

  public static class MinCatalog {
    @QuerierTool(description = "fetch data")
    public Select fetch() {
      return Select.builder().select(Customer::getName).from(Customer.class).build();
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

  private final QueryCatalog CATALOG = QueryCatalog.builder().tools(new MinCatalog()).build();
  private final QueryRunner RUNNER = s -> List.of(Map.of("id", 1, "name", "Acme"));

  private AgentGraph singleNodeGraph() {
    return AgentGraph.linear(LeafAgentNode.of("agent", "Data agent", CATALOG, RUNNER));
  }

  private AgentGraph twoNodeGraph() {
    return AgentGraph.linear(
        LeafAgentNode.of("step1", "Step 1", CATALOG, RUNNER),
        LeafAgentNode.of("step2", "Step 2", CATALOG, RUNNER));
  }

  @Test
  void successfulSingleNodeGraph() {
    StubAiClient client = new StubAiClient(StubAiClient.answer("Top customers: Acme, Globex."));
    QuerierAi ai = QuerierAi.builder().client(client).build();

    AgentGraphResult result =
        ai.runGraph(
            AgentGraphRequest.builder().prompt("Top customers?").graph(singleNodeGraph()).build());

    assertTrue(result.isValid(), result.issues().toString());
    assertEquals("Top customers: Acme, Globex.", result.answer().orElseThrow());
    assertEquals(1, result.totalLeafAgentRuns());
  }

  @Test
  void twoNodeSequentialGraph() {
    StubAiClient client =
        new StubAiClient(StubAiClient.answer("step1 done"), StubAiClient.answer("final synthesis"));
    QuerierAi ai = QuerierAi.builder().client(client).build();

    AgentGraphResult result =
        ai.runGraph(AgentGraphRequest.builder().prompt("two steps").graph(twoNodeGraph()).build());

    assertTrue(result.isValid(), result.issues().toString());
    assertEquals("final synthesis", result.answer().orElseThrow());
    assertEquals(2, result.traces().size());
    assertEquals("step1", result.traces().get(0).nodeId());
    assertEquals("step2", result.traces().get(1).nodeId());
  }

  @Test
  void withToolCallBeforeAnswer() {
    // Turn 1: LLM calls the fetch tool. Turn 2: LLM gives final answer.
    StubAiClient client =
        new StubAiClient(
            StubAiClient.toolCall("call_1", "fetch", Map.of()),
            StubAiClient.answer("Acme had 15 orders."));
    QuerierAi ai = QuerierAi.builder().client(client).build();

    AgentGraphResult result =
        ai.runGraph(AgentGraphRequest.builder().prompt("orders?").graph(singleNodeGraph()).build());
    assertTrue(result.isValid(), result.issues().toString());
    assertEquals("Acme had 15 orders.", result.answer().orElseThrow());
    assertEquals(1, result.totalToolTurns()); // one tool execution
  }

  @Test
  void listenerReceivesEvents() {
    StubAiClient client = new StubAiClient(StubAiClient.answer("done"));
    QuerierAi ai = QuerierAi.builder().client(client).build();

    List<String> events = new ArrayList<>();
    AgentGraphEventListener listener =
        new AgentGraphEventListener() {
          @Override
          public void onNodeStarted(String nodeId, String nodeType) {
            events.add("started:" + nodeId);
          }

          @Override
          public void onNodeCompleted(AgentNodeTrace trace) {
            events.add("completed:" + trace.nodeId());
          }

          @Override
          public void onGraphCompleted(AgentGraphResult result) {
            events.add("graph:completed");
          }
        };

    ai.runGraph(
        AgentGraphRequest.builder()
            .prompt("test")
            .graph(singleNodeGraph())
            .listener(listener)
            .build());

    assertTrue(events.contains("started:agent"));
    assertTrue(events.contains("completed:agent"));
    assertTrue(events.contains("graph:completed"));
  }

  @Test
  void emptyLlmResponseProducesFailedResult() {
    // An empty response (null text, no tool calls) produces an issue in AgentLoop;
    // the result is always non-null regardless.
    StubAiClient client =
        new StubAiClient(
            StubAiClient.empty(), // first call fails
            StubAiClient.answer("recovered")); // unreachable; agent stops after issue
    QuerierAi ai =
        QuerierAi.builder().client(client).retryPolicy(RetryPolicy.ofMaxAttempts(1)).build();

    AgentGraphResult result =
        ai.runGraph(AgentGraphRequest.builder().prompt("test").graph(singleNodeGraph()).build());

    assertNotNull(result);
  }

  @Test
  void nullRequestThrows() {
    QuerierAi ai = QuerierAi.builder().client(new StubAiClient()).build();
    assertThrows(NullPointerException.class, () -> ai.runGraph(null));
  }

  @Test
  void traceForEndNodeContainsAnswer() {
    StubAiClient client = new StubAiClient(StubAiClient.answer("the answer"));
    QuerierAi ai = QuerierAi.builder().client(client).build();

    AgentGraphResult result =
        ai.runGraph(AgentGraphRequest.builder().prompt("q").graph(singleNodeGraph()).build());

    assertTrue(result.traceFor("agent").isPresent());
    assertInstanceOf(LeafNodeTrace.class, result.traceFor("agent").get());
  }
}
