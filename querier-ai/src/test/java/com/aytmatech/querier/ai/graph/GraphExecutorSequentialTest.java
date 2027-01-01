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
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

class GraphExecutorSequentialTest {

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
    public Select fetch() {
      return Select.builder().select(Customer::getName).from(Customer.class).build();
    }
  }

  static class StubAiClient implements AiClient {
    private final Deque<AiResponse> responses;
    final List<String> receivedPrompts = new ArrayList<>();

    StubAiClient(AiResponse... responses) {
      this.responses = new ArrayDeque<>(List.of(responses));
    }

    static AiResponse answer(String text) {
      return AiResponse.builder().text(text).build();
    }

    @Override
    public AiResponse send(AiRequest request) throws AiException {
      // Capture the first USER role message for context-propagation verification
      request.messages().stream()
          .filter(m -> AiRequest.ROLE_USER.equals(m.role()) && m.content() != null)
          .findFirst()
          .ifPresent(m -> receivedPrompts.add(m.content()));
      if (responses.isEmpty())
        throw new AiException(AiErrorCategory.PROVIDER_ERROR, "No more stub responses");
      return responses.poll();
    }

    @Override
    public CompletableFuture<AiResponse> sendAsync(AiRequest request) throws AiException {
      // Capture the first USER role message for context-propagation verification
      request.messages().stream()
          .filter(m -> AiRequest.ROLE_USER.equals(m.role()) && m.content() != null)
          .findFirst()
          .ifPresent(m -> receivedPrompts.add(m.content()));
      if (responses.isEmpty())
        throw new AiException(AiErrorCategory.PROVIDER_ERROR, "No more stub responses");
      return CompletableFuture.completedFuture(responses.poll());
    }

    @Override
    public AiCapabilities capabilities() {
      return AiCapabilities.defaults();
    }
  }

  private static final QueryCatalog CATALOG =
      QueryCatalog.builder().tools(new MinCatalog()).build();

  private LeafAgentNode leaf(String id, String specificPrompt) {
    return LeafAgentNode.builder()
        .id(id)
        .description(id)
        .prompt(specificPrompt)
        .catalog(CATALOG)
        .runner(s -> List.of(Map.of("result", id + "_data")))
        .build();
  }

  @Test
  void linearChainRunsInOrder() {
    StubAiClient client =
        new StubAiClient(
            StubAiClient.answer("step1 done"),
            StubAiClient.answer("step2 done"),
            StubAiClient.answer("final done"));

    AgentGraph graph =
        AgentGraph.linear(
            leaf("step1", "do step 1"), leaf("step2", "do step 2"), leaf("final", "synthesize"));

    GraphExecutor executor = new GraphExecutor(client, RetryPolicy.disabled());
    AgentGraphResult result =
        executor.run(AgentGraphRequest.builder().prompt("chain test").graph(graph).build());

    assertTrue(result.isValid(), result.issues().toString());
    assertEquals("final done", result.answer().orElseThrow());
    assertEquals(3, result.traces().size());
    assertEquals("step1", result.traces().get(0).nodeId());
    assertEquals("step2", result.traces().get(1).nodeId());
    assertEquals("final", result.traces().get(2).nodeId());
  }

  @Test
  void contextAccumulatesAcrossSteps() {
    // The second step's effective prompt should contain the first step's answer in
    // [EXECUTION CONTEXT] because GraphExecutor accumulates node answers.
    StubAiClient client =
        new StubAiClient(StubAiClient.answer("step1_answer"), StubAiClient.answer("final_answer"));

    AgentGraph graph =
        AgentGraph.linear(leaf("step1", "do step 1"), leaf("step2", "do step 2 using context"));

    GraphExecutor executor = new GraphExecutor(client, RetryPolicy.disabled());
    executor.run(AgentGraphRequest.builder().prompt("ctx test").graph(graph).build());

    // The USER message captured for step2 should contain step1's answer in the context block
    List<String> receivedPrompts = client.receivedPrompts;
    boolean foundContext = receivedPrompts.stream().anyMatch(p -> p.contains("step1_answer"));
    assertTrue(foundContext, "Expected step1's answer to appear in step2's prompt context");
  }
}
