package com.aytmatech.querier.ai.graph;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.Select;
import com.aytmatech.querier.ai.AiCapabilities;
import com.aytmatech.querier.ai.AiClient;
import com.aytmatech.querier.ai.AiRequest;
import com.aytmatech.querier.ai.AiResponse;
import com.aytmatech.querier.ai.catalog.QuerierTool;
import com.aytmatech.querier.ai.catalog.QueryCatalog;
import com.aytmatech.querier.ai.error.AiErrorCategory;
import com.aytmatech.querier.ai.error.AiException;
import com.aytmatech.querier.ai.retry.RetryPolicy;
import com.aytmatech.querier.annotation.Table;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class GraphExecutorParallelTest {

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
    @QuerierTool(description = "t")
    public Select t() {
      return Select.builder().select(Customer::getName).from(Customer.class).build();
    }
  }

  static class StubAiClient implements AiClient {
    private final ConcurrentLinkedDeque<String> responses = new ConcurrentLinkedDeque<>();
    final AtomicInteger callCount = new AtomicInteger(0);

    StubAiClient(String... responses) {
      for (String r : responses) this.responses.offer(r);
    }

    @Override
    public AiResponse send(AiRequest request) throws AiException {
      callCount.incrementAndGet();
      String json =
          responses.isEmpty()
              ? "{\"action\":\"answer\",\"answer\":\"parallel answer\"}"
              : responses.poll();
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

  private static final QueryCatalog C = QueryCatalog.builder().tools(new MinCatalog()).build();
  private static final com.aytmatech.querier.QueryRunner R = s -> List.of(Map.of("v", 1));

  @Test
  void parallelBranchesAllRun() {
    StubAiClient client =
        new StubAiClient(
            // start + 3 parallel branches + 1 synthesis = 5 LLM calls
            "{\"action\":\"answer\",\"answer\":\"answer A\"}",
            "{\"action\":\"answer\",\"answer\":\"answer B\"}",
            "{\"action\":\"answer\",\"answer\":\"answer C\"}",
            "{\"action\":\"answer\",\"answer\":\"answer D\"}",
            "{\"action\":\"answer\",\"answer\":\"answer E\"}");

    AgentGraph graph =
        AgentGraph.fanOut(
            LeafAgentNode.of("start", "start", C, R),
            List.of(
                LeafAgentNode.of("sales", "sales", C, R),
                LeafAgentNode.of("inventory", "inventory", C, R),
                LeafAgentNode.of("finance", "finance", C, R)),
            LeafAgentNode.of("synthesis", "synthesis", C, R));

    GraphExecutor executor = new GraphExecutor(client, RetryPolicy.disabled());
    AgentGraphResult result =
        executor.run(AgentGraphRequest.builder().prompt("parallel test").graph(graph).build());

    assertTrue(result.isValid(), result.issues().toString());
    assertEquals(5, result.traces().size()); // start + 3 branches + synthesis
  }
}
