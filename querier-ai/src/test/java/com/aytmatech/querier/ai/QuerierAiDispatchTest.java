package com.aytmatech.querier.ai;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.OrderBy;
import com.aytmatech.querier.Select;
import com.aytmatech.querier.ai.catalog.QuerierParam;
import com.aytmatech.querier.ai.catalog.QuerierTool;
import com.aytmatech.querier.ai.catalog.QueryCatalog;
import com.aytmatech.querier.ai.catalog.ToolParameterValidator;
import com.aytmatech.querier.ai.dispatch.DispatchRequest;
import com.aytmatech.querier.ai.dispatch.DispatchResult;
import com.aytmatech.querier.ai.error.AiErrorCategory;
import com.aytmatech.querier.ai.error.AiException;
import com.aytmatech.querier.ai.retry.RetryPolicy;
import com.aytmatech.querier.annotation.Table;
import java.math.BigDecimal;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class QuerierAiDispatchTest {

  @Table("customers")
  static class Customer {
    public String getName() {
      return null;
    }

    public int getId() {
      return 0;
    }

    public BigDecimal getRevenue() {
      return BigDecimal.ZERO;
    }
  }

  static class StubAiClient implements AiClient {
    private final Deque<String> responses;

    StubAiClient(String... responses) {
      this.responses = new ArrayDeque<>(List.of(responses));
    }

    @Override
    public AiResponse send(AiRequest request) throws AiException {
      if (responses.isEmpty())
        throw new AiException(AiErrorCategory.PROVIDER_ERROR, "No more stub responses");
      String json = responses.poll();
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

  public static class SalesCatalog {
    @QuerierTool(description = "Top customers by revenue")
    public Select topCustomers(@QuerierParam(description = "Max results, 1-100") int limit) {
      return Select.builder()
          .select(Customer::getName)
          .select(Customer::getRevenue)
          .from(Customer.class)
          .orderBy(OrderBy.desc(Customer::getRevenue))
          .limit(limit)
          .build();
    }
  }

  private QueryCatalog catalog;
  private QuerierAi querierAi;

  @BeforeEach
  void setUp() {
    catalog =
        QueryCatalog.builder()
            .tools(new SalesCatalog())
            .validator(
                "topCustomers",
                "limit",
                ToolParameterValidator.of(n -> (int) n >= 1 && (int) n <= 100, "limit 1-100"))
            .build();
  }

  @Test
  void successfulDispatchReturnsValidResult() {
    StubAiClient client =
        new StubAiClient(
            "{\"tool\":\"topCustomers\",\"arguments\":{\"limit\":10},\"no_match\":false,\"note\":null}");

    querierAi = QuerierAi.builder().client(client).build();

    DispatchResult result =
        querierAi.dispatch(
            DispatchRequest.builder().prompt("Top 10 customers").catalog(catalog).build());

    assertTrue(result.isValid(), result.issues().toString());
    assertEquals("topCustomers", result.toolName().orElse(null));
    assertTrue(result.query().isPresent());
  }

  @Test
  void noMatchResponseReturnsInvalidResult() {
    StubAiClient client =
        new StubAiClient(
            "{\"tool\":null,\"arguments\":{},\"no_match\":true,\"note\":\"no matching tool\"}");

    querierAi = QuerierAi.builder().client(client).build();

    DispatchResult result =
        querierAi.dispatch(
            DispatchRequest.builder().prompt("unknown request").catalog(catalog).build());

    assertFalse(result.isValid());
    assertTrue(result.interpretationNote().isPresent());
  }

  @Test
  void retryPolicyRetriesOnValidationFailure() {
    // First response has invalid limit (triggers validator), second is valid
    StubAiClient client =
        new StubAiClient(
            "{\"tool\":\"topCustomers\",\"arguments\":{\"limit\":999},\"no_match\":false,\"note\":null}",
            "{\"tool\":\"topCustomers\",\"arguments\":{\"limit\":10},\"no_match\":false,\"note\":null}");

    querierAi =
        QuerierAi.builder().client(client).retryPolicy(RetryPolicy.ofMaxAttempts(1)).build();

    DispatchResult result =
        querierAi.dispatch(
            DispatchRequest.builder().prompt("Top customers").catalog(catalog).build());

    assertTrue(result.isValid(), result.issues().toString());
  }

  @Test
  void noRetryWhenPolicyDisabled() {
    StubAiClient client =
        new StubAiClient(
            "{\"tool\":\"topCustomers\",\"arguments\":{\"limit\":999},\"no_match\":false,\"note\":null}");

    querierAi = QuerierAi.builder().client(client).retryPolicy(RetryPolicy.disabled()).build();

    DispatchResult result =
        querierAi.dispatch(
            DispatchRequest.builder().prompt("Top customers").catalog(catalog).build());

    assertFalse(result.isValid());
    assertTrue(result.issues().stream().anyMatch(i -> i.contains("limit 1-100")));
  }

  @Test
  void nullRequestThrows() {
    querierAi = QuerierAi.builder().client(new StubAiClient()).build();
    assertThrows(NullPointerException.class, () -> querierAi.dispatch(null));
  }
}
