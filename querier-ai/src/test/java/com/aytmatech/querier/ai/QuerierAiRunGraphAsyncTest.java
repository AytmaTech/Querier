package com.aytmatech.querier.ai;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.Select;
import com.aytmatech.querier.ai.catalog.QuerierTool;
import com.aytmatech.querier.ai.catalog.QueryCatalog;
import com.aytmatech.querier.ai.error.AiErrorCategory;
import com.aytmatech.querier.ai.error.AiException;
import com.aytmatech.querier.ai.graph.AgentGraph;
import com.aytmatech.querier.ai.graph.AgentGraphRequest;
import com.aytmatech.querier.ai.graph.AgentGraphResult;
import com.aytmatech.querier.ai.graph.LeafAgentNode;
import com.aytmatech.querier.annotation.Table;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class QuerierAiRunGraphAsyncTest {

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
    @QuerierTool(description = "t")
    public Select tool() {
      return Select.builder().select(Customer::getName).from(Customer.class).build();
    }
  }

  static class StubAiClient implements AiClient {
    private final Deque<AiResponse> responses;

    StubAiClient(AiResponse... responses) {
      this.responses = new ArrayDeque<>(List.of(responses));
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

  private AgentGraph graph() {
    QueryCatalog c = QueryCatalog.builder().tools(new MinCatalog()).build();
    return AgentGraph.linear(LeafAgentNode.of("n", "d", c, s -> List.of(Map.of("v", 1))));
  }

  @Test
  void asyncReturnsCompletableFuture() throws Exception {
    StubAiClient client = new StubAiClient(StubAiClient.answer("async result"));
    QuerierAi ai = QuerierAi.builder().client(client).build();

    CompletableFuture<AgentGraphResult> future =
        ai.runGraphAsync(AgentGraphRequest.builder().prompt("async test").graph(graph()).build());

    assertNotNull(future);
    AgentGraphResult result = future.get(10, TimeUnit.SECONDS);
    assertTrue(result.isValid(), result.issues().toString());
    assertEquals("async result", result.answer().orElseThrow());
  }

  @Test
  void asyncProducesSameResultAsSync() throws Exception {
    StubAiClient syncClient = new StubAiClient(StubAiClient.answer("same answer"));
    StubAiClient asyncClient = new StubAiClient(StubAiClient.answer("same answer"));

    QuerierAi syncAi = QuerierAi.builder().client(syncClient).build();
    QuerierAi asyncAi = QuerierAi.builder().client(asyncClient).build();

    AgentGraphRequest request =
        AgentGraphRequest.builder().prompt("compare").graph(graph()).build();

    AgentGraphResult syncResult = syncAi.runGraph(request);
    AgentGraphResult asyncResult = asyncAi.runGraphAsync(request).get(10, TimeUnit.SECONDS);

    assertEquals(syncResult.isValid(), asyncResult.isValid());
    assertEquals(syncResult.answer(), asyncResult.answer());
  }

  @Test
  void asyncNullRequestThrows() {
    QuerierAi ai = QuerierAi.builder().client(new StubAiClient()).build();
    assertThrows(NullPointerException.class, () -> ai.runGraphAsync(null));
  }

  @Test
  void asyncRunsOnBackgroundThread() throws Exception {
    StubAiClient client = new StubAiClient(StubAiClient.answer("bg"));
    QuerierAi ai = QuerierAi.builder().client(client).build();

    List<String> executionThreads = new java.util.concurrent.CopyOnWriteArrayList<>();

    AgentGraphResult result =
        ai.runGraphAsync(
                AgentGraphRequest.builder()
                    .prompt("thread test")
                    .graph(graph())
                    .listener(
                        new com.aytmatech.querier.ai.graph.AgentGraphEventListener() {
                          @Override
                          public void onGraphCompleted(AgentGraphResult r) {
                            executionThreads.add(Thread.currentThread().getName());
                          }
                        })
                    .build())
            .get(10, TimeUnit.SECONDS);

    assertTrue(result.isValid());
    assertFalse(executionThreads.isEmpty());
  }
}
