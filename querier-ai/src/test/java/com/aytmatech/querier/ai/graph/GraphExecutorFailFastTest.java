package com.aytmatech.querier.ai.graph;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.Select;
import com.aytmatech.querier.ai.AiCapabilities;
import com.aytmatech.querier.ai.AiClient;
import com.aytmatech.querier.ai.AiRequest;
import com.aytmatech.querier.ai.AiResponse;
import com.aytmatech.querier.ai.catalog.QuerierTool;
import com.aytmatech.querier.ai.catalog.QueryCatalog;
import com.aytmatech.querier.ai.error.AiException;
import com.aytmatech.querier.ai.retry.RetryPolicy;
import com.aytmatech.querier.annotation.Table;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedDeque;
import org.junit.jupiter.api.Test;

class GraphExecutorFailFastTest {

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
    public Select t() {
      return Select.builder().select(Customer::getName).from(Customer.class).build();
    }
  }

  /**
   * Thread-safe stub client. When the deque is exhausted, returns a default plain-text answer so
   * that nodes which run after the pre-canned responses are consumed still complete normally.
   */
  static class FailingAiClient implements AiClient {
    private static final AiResponse DEFAULT = AiResponse.builder().text("default").build();
    private final ConcurrentLinkedDeque<AiResponse> responses;

    FailingAiClient(AiResponse... responses) {
      this.responses = new ConcurrentLinkedDeque<>(List.of(responses));
    }

    static AiResponse answer(String text) {
      return AiResponse.builder().text(text).build();
    }

    static AiResponse empty() {
      return AiResponse.builder().build();
    }

    @Override
    public AiResponse send(AiRequest request) throws AiException {
      return responses.isEmpty() ? DEFAULT : responses.poll();
    }

    @Override
    public CompletableFuture<AiResponse> sendAsync(AiRequest request) throws AiException {
      AiResponse resp = responses.isEmpty() ? DEFAULT : responses.poll();
      return CompletableFuture.completedFuture(resp);
    }

    @Override
    public AiCapabilities capabilities() {
      return AiCapabilities.defaults();
    }
  }

  private static final QueryCatalog C = QueryCatalog.builder().tools(new MinCatalog()).build();
  private static final com.aytmatech.querier.QueryRunner R = s -> List.of();

  @Test
  void failFastTrueSkipsDownstreamWhenUpstreamFails() {
    // An empty response (null text, no tool calls) causes AgentLoop to return a failed result.
    // With failFast=true (default), step2 must be skipped.
    FailingAiClient client = new FailingAiClient(FailingAiClient.empty());

    AgentGraph graph =
        AgentGraph.linear(
            LeafAgentNode.of("step1", "s1", C, R), LeafAgentNode.of("step2", "s2", C, R));

    GraphExecutor executor = new GraphExecutor(client, RetryPolicy.disabled());
    AgentGraphResult result =
        executor.run(AgentGraphRequest.builder().prompt("fail test").graph(graph).build());

    assertFalse(result.isValid());
    AgentNodeTrace step2 = result.traceFor("step2").orElseThrow();
    assertInstanceOf(SkippedNodeTrace.class, step2);
    assertTrue(step2.issues().get(0).contains("upstream node failed"));
  }

  @Test
  void failFastFalseContinuesWithPartialResults() {
    // step1 and step2 are parallel start nodes; one gets an empty response (fails),
    // the other gets a valid text answer (succeeds). With failFast=false, the final
    // node still runs using the DEFAULT response from the exhausted deque.
    FailingAiClient client =
        new FailingAiClient(FailingAiClient.empty(), FailingAiClient.answer("step ran"));

    AgentGraph graph =
        AgentGraph.builder()
            .node(LeafAgentNode.of("step1", "s1", C, R))
            .node(LeafAgentNode.of("step2", "s2", C, R))
            .node(LeafAgentNode.of("final", "f", C, R))
            .edge("step1", "final")
            .edge("step2", "final")
            .endNode("final")
            .build();

    GraphExecutor executor = new GraphExecutor(client, RetryPolicy.disabled());
    AgentGraphResult result =
        executor.run(
            AgentGraphRequest.builder()
                .prompt("partial test")
                .graph(graph)
                .failFast(false)
                .build());

    // final receives the DEFAULT answer → valid
    assertTrue(result.isValid());
    // At least one of step1/step2 received the empty response → invalid
    assertTrue(result.traces().stream().anyMatch(t -> !t.isValid()));
  }
}
