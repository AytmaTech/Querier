package com.aytmatech.querier.ai.graph;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.QueryRunner;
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
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

class GraphExecutorConditionalTest {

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
    private final Deque<String> responses;

    StubAiClient(String... responses) {
      this.responses = new ArrayDeque<>(List.of(responses));
    }

    @Override
    public AiResponse send(AiRequest request) throws AiException {
      String json =
          responses.isEmpty() ? "{\"action\":\"answer\",\"answer\":\"default\"}" : responses.poll();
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
  private static final QueryRunner R = s -> List.of(Map.of("v", 1));

  @Test
  void trueConditionRunsTargetNode() {
    // analysis answers "HIGH RISK detected" → risk_path condition is true
    StubAiClient client =
        new StubAiClient(
            "{\"action\":\"answer\",\"answer\":\"HIGH RISK detected\"}",
            "{\"action\":\"answer\",\"answer\":\"risk assessed\"}",
            "{\"action\":\"answer\",\"answer\":\"final\"}");

    AgentGraph graph =
        AgentGraph.builder()
            .node(LeafAgentNode.of("analysis", "analysis", C, R))
            .node(LeafAgentNode.of("risk_path", "risk", C, R))
            .node(LeafAgentNode.of("normal_path", "normal", C, R))
            .node(LeafAgentNode.of("final", "final", C, R))
            .conditionalEdge(
                "analysis", "risk_path", ctx -> ctx.sourceAnswer().orElse("").contains("HIGH RISK"))
            .conditionalEdge(
                "analysis",
                "normal_path",
                ctx -> !ctx.sourceAnswer().orElse("").contains("HIGH RISK"))
            .edge("risk_path", "final")
            .edge("normal_path", "final")
            .build();

    GraphExecutor executor = new GraphExecutor(client, RetryPolicy.disabled());
    AgentGraphResult result =
        executor.run(
            AgentGraphRequest.builder()
                .prompt("routing test")
                .graph(graph)
                .failFast(false)
                .build());

    assertTrue(result.isValid(), result.issues().toString());
    assertTrue(
        result.traceFor("risk_path").map(t -> !(t instanceof SkippedNodeTrace)).orElse(false));
    assertTrue(
        result.traceFor("normal_path").map(t -> t instanceof SkippedNodeTrace).orElse(false));
  }

  @Test
  void falseConditionProducesSkippedTrace() {
    // analysis answers "all clear" → risk_path condition is false
    StubAiClient client =
        new StubAiClient(
            "{\"action\":\"answer\",\"answer\":\"all clear\"}",
            "{\"action\":\"answer\",\"answer\":\"normal report\"}",
            "{\"action\":\"answer\",\"answer\":\"done\"}");

    AgentGraph graph =
        AgentGraph.builder()
            .node(LeafAgentNode.of("analysis", "analysis", C, R))
            .node(LeafAgentNode.of("risk_path", "risk", C, R))
            .node(LeafAgentNode.of("normal_path", "normal", C, R))
            .node(LeafAgentNode.of("final", "final", C, R))
            .conditionalEdge(
                "analysis", "risk_path", ctx -> ctx.sourceAnswer().orElse("").contains("HIGH RISK"))
            .conditionalEdge(
                "analysis",
                "normal_path",
                ctx -> !ctx.sourceAnswer().orElse("").contains("HIGH RISK"))
            .edge("risk_path", "final")
            .edge("normal_path", "final")
            .build();

    GraphExecutor executor = new GraphExecutor(client, RetryPolicy.disabled());
    AgentGraphResult result =
        executor.run(
            AgentGraphRequest.builder()
                .prompt("routing test")
                .graph(graph)
                .failFast(false)
                .build());

    assertTrue(result.isValid(), result.issues().toString());
    assertTrue(
        result.traceFor("normal_path").map(t -> !(t instanceof SkippedNodeTrace)).orElse(false));
    // risk_path should be skipped
    AgentNodeTrace riskTrace = result.traceFor("risk_path").orElseThrow();
    assertInstanceOf(SkippedNodeTrace.class, riskTrace);
    assertTrue(riskTrace.issues().get(0).contains("no applicable conditional edge"));
  }
}
