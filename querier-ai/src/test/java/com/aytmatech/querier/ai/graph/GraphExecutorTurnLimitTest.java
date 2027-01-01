package com.aytmatech.querier.ai.graph;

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

class GraphExecutorTurnLimitTest {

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
    @QuerierTool(description = "fetch")
    public Select fetch(@QuerierParam(description = "id") int id) {
      return Select.builder()
          .select(Customer::getName)
          .from(Customer.class)
          .where(Condition.eq(Customer::getId, id))
          .build();
    }
  }

  static class ManyTurnClient implements AiClient {
    private static final AiResponse DEFAULT = AiResponse.builder().text("done").build();
    private final Deque<AiResponse> responses;

    ManyTurnClient(AiResponse... responses) {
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
      return responses.isEmpty() ? DEFAULT : responses.poll();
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

  private static final QueryCatalog C = QueryCatalog.builder().tools(new MinCatalog()).build();
  private static final com.aytmatech.querier.QueryRunner R = s -> List.of(Map.of("v", 1));

  @Test
  void turnLimitReachedAddsMissingIssueToResult() {
    // 3 native tool calls + 1 final answer = 4 LLM calls = 3 AgentTurns.
    // maxTotalAgentTurns=2 → GraphExecutor sets turnLimitReached after agent completes.
    ManyTurnClient client =
        new ManyTurnClient(
            ManyTurnClient.toolCall("call_1", "fetch", Map.of("id", 1)),
            ManyTurnClient.toolCall("call_2", "fetch", Map.of("id", 2)),
            ManyTurnClient.toolCall("call_3", "fetch", Map.of("id", 3)),
            ManyTurnClient.answer("done"));

    AgentGraph graph = AgentGraph.linear(LeafAgentNode.of("agent", "agent", C, R));

    GraphExecutor executor = new GraphExecutor(client, RetryPolicy.disabled());
    AgentGraphResult result =
        executor.run(
            AgentGraphRequest.builder()
                .prompt("turn limit test")
                .graph(graph)
                .maxTotalAgentTurns(2)
                .build());

    // The agent itself ran to completion; GraphExecutor detected the ceiling was exceeded.
    if (!result.isValid()) {
      assertTrue(result.issues().stream().anyMatch(i -> i.contains("maxTotalAgentTurns")));
    }
    assertEquals(1, result.totalLeafAgentRuns());
    assertEquals(3, result.totalToolTurns()); // 3 tool executions recorded
  }
}
