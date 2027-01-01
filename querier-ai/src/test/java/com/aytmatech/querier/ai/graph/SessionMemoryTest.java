package com.aytmatech.querier.ai.graph;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.Select;
import com.aytmatech.querier.ai.*;
import com.aytmatech.querier.ai.catalog.QuerierTool;
import com.aytmatech.querier.ai.catalog.QueryCatalog;
import com.aytmatech.querier.ai.error.AiErrorCategory;
import com.aytmatech.querier.ai.error.AiException;
import com.aytmatech.querier.annotation.Table;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

class SessionMemoryTest {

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

  static class StubAiClient implements AiClient {
    private static final AiResponse DEFAULT = AiResponse.builder().text("done").build();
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

  static class InMemoryMemoryStore implements SessionMemoryStore {
    final Map<String, String> store = new HashMap<>();
    int loadCount = 0;
    int saveCount = 0;

    @Override
    public Optional<String> load(String sessionId) {
      loadCount++;
      return Optional.ofNullable(store.get(sessionId));
    }

    @Override
    public void save(String sessionId, String summary) {
      saveCount++;
      store.put(sessionId, summary);
    }
  }

  private AgentGraph singleNodeGraph() {
    return AgentGraph.linear(
        LeafAgentNode.of(
            "n",
            "d",
            QueryCatalog.builder().tools(new MinCatalog()).build(),
            s -> List.of(Map.of("v", 1))));
  }

  @Test
  void sessionMemoryLoadedAndInjectedIntoContext() {
    InMemoryMemoryStore store = new InMemoryMemoryStore();
    store.store.put("user-1", "Previous analysis: revenue was $500k");

    // Turn 1: LLM calls the "t" tool (no parameters). Turn 2: LLM gives final answer.
    StubAiClient client =
        new StubAiClient(
            StubAiClient.toolCall("call_1", "t", Map.of()),
            StubAiClient.answer("done with memory"));

    QuerierAi ai = QuerierAi.builder().client(client).build();

    AgentGraphResult result =
        ai.runGraph(
            AgentGraphRequest.builder()
                .prompt("test")
                .graph(singleNodeGraph())
                .sessionId("user-1")
                .memoryStore(store)
                .build());

    assertEquals(1, store.loadCount);
    assertTrue(result.isValid(), result.issues().toString());
    assertEquals(1, store.saveCount);
  }

  @Test
  void sessionMemorySavedAfterExecution() {
    InMemoryMemoryStore store = new InMemoryMemoryStore();

    StubAiClient client = new StubAiClient(StubAiClient.answer("final answer text"));

    QuerierAi ai = QuerierAi.builder().client(client).build();

    ai.runGraph(
        AgentGraphRequest.builder()
            .prompt("test")
            .graph(singleNodeGraph())
            .sessionId("user-2")
            .memoryStore(store)
            .build());

    assertEquals("final answer text", store.store.get("user-2"));
  }

  @Test
  void customSummarizerUsed() {
    InMemoryMemoryStore store = new InMemoryMemoryStore();

    StubAiClient client = new StubAiClient(StubAiClient.answer("long answer here"));

    QuerierAi ai = QuerierAi.builder().client(client).build();

    ai.runGraph(
        AgentGraphRequest.builder()
            .prompt("test")
            .graph(singleNodeGraph())
            .sessionId("user-3")
            .memoryStore(store)
            .memorySummarizer(result -> "CUSTOM: " + result.answer().orElse(""))
            .build());

    assertEquals("CUSTOM: long answer here", store.store.get("user-3"));
  }

  @Test
  void noMemoryWhenSessionIdNull() {
    InMemoryMemoryStore store = new InMemoryMemoryStore();

    StubAiClient client = new StubAiClient(StubAiClient.answer("done"));

    QuerierAi ai = QuerierAi.builder().client(client).build();

    ai.runGraph(
        AgentGraphRequest.builder()
            .prompt("test")
            .graph(singleNodeGraph())
            .memoryStore(store) // memoryStore set but no sessionId
            .build());

    assertEquals(0, store.loadCount);
    assertEquals(0, store.saveCount);
  }
}
