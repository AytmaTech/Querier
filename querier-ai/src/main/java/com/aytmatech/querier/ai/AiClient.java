package com.aytmatech.querier.ai;

import com.aytmatech.querier.ai.error.AiException;
import java.util.concurrent.CompletableFuture;

/**
 * Provider-neutral interface used by all Querier AI features to communicate with an
 * OpenAI-compatible language model endpoint.
 *
 * <p>The default implementation is {@link com.aytmatech.querier.ai.client.OpenAiCompatibleClient}.
 * Alternative implementations (test stubs, custom transports) can be substituted freely.
 *
 * <p>Usage:
 *
 * <pre>{@code
 * AiClient client = AiClient.builder()
 *     .apiKey(System.getenv("QUERIER_AI_API_KEY"))
 *     .baseUrl(System.getenv("QUERIER_AI_BASE_URL"))
 *     .model(System.getenv("QUERIER_AI_MODEL"))
 *     .build();
 * }</pre>
 */
public interface AiClient {

  /**
   * Sends a request to the configured endpoint and returns a normalised response.
   *
   * @param request the normalised request
   * @return normalised response
   * @throws AiException on any transport, authentication, rate-limit, or parsing failure
   */
  AiResponse send(AiRequest request) throws AiException;

  /**
   * Sends a request to the configured endpoint asynchronously and returns a future that completes
   * with the normalised response when the HTTP response arrives.
   *
   * <p>Does not block the calling thread. The returned {@link CompletableFuture} is backed by the
   * HTTP client's NIO event loop so no thread is occupied during network I/O wait. Use this in
   * async flows — specifically inside {@code thenComposeAsync} chains in the multi-agent graph
   * executor — to keep pool threads free for other work.
   *
   * <p>Capability checks are performed <em>eagerly</em> (before submitting to the HTTP layer) and
   * throw {@link AiException} directly. All transport-level failures (timeout, connection refused,
   * malformed response) complete the returned future exceptionally with a {@link
   * java.util.concurrent.CompletionException} wrapping an {@link AiException}.
   *
   * <p>Example async agent turn:
   *
   * <pre>{@code
   * client.sendAsync(aiRequest)
   *       .thenComposeAsync(response -> processResponseAsync(response, state))
   *       .exceptionally(ex -> buildFailedResult(ex.getCause()));
   * }</pre>
   *
   * @param request the normalised request; must not be null
   * @return a future that completes with the response or completes exceptionally on failure
   * @throws AiException eagerly if capability checks fail before the HTTP call is submitted
   */
  CompletableFuture<AiResponse> sendAsync(AiRequest request) throws AiException;

  /**
   * Returns the declared capabilities of the endpoint/model.
   *
   * @return Returns the capability profile of this client's configured endpoint/model. Feature code
   *     must check required capabilities before use.
   */
  AiCapabilities capabilities();

  /**
   * Convenience factory: creates an {@link com.aytmatech.querier.ai.client.OpenAiCompatibleClient}
   * from the provided endpoint.
   *
   * @param endpoint connection configuration (base URL, key, model, timeouts)
   * @return a new {@link AiClient} instance
   */
  static AiClient of(AiEndpoint endpoint) {
    return of(endpoint, AiCapabilities.defaults());
  }

  /**
   * Convenience factory: creates an {@link com.aytmatech.querier.ai.client.OpenAiCompatibleClient}
   * from the provided endpoint and declared capabilities.
   *
   * @param endpoint connection configuration (base URL, key, model, timeouts)
   * @param capabilities declared capabilities of the endpoint/model
   * @return a new {@link AiClient} instance
   */
  static AiClient of(AiEndpoint endpoint, AiCapabilities capabilities) {
    return new com.aytmatech.querier.ai.client.OpenAiCompatibleClient(endpoint, capabilities);
  }

  /**
   * Convenience factory: creates an {@link com.aytmatech.querier.ai.client.OpenAiCompatibleClient}
   * from the provided endpoint and declared capabilities.
   *
   * @return Returns a {@link Builder} that produces an {@link
   *     com.aytmatech.querier.ai.client.OpenAiCompatibleClient}.
   */
  static Builder builder() {
    return new Builder();
  }

  /** Convenience builder that mirrors the most common {@link AiEndpoint} settings. */
  final class Builder {

    private final AiEndpoint.Builder endpointBuilder = AiEndpoint.builder();
    private AiCapabilities capabilities = AiCapabilities.defaults();

    private Builder() {}

    /**
     * Sets the base URL of the endpoint.
     *
     * @param apiKey the API key to use for authentication
     * @return this builder
     */
    public Builder apiKey(String apiKey) {
      endpointBuilder.apiKey(apiKey);
      return this;
    }

    /**
     * Sets the base URL of the endpoint.
     *
     * @param baseUrl the base URL of the endpoint (e.g. {@code https://api.openai.com/v1})
     * @return this builder
     */
    public Builder baseUrl(String baseUrl) {
      endpointBuilder.baseUrl(baseUrl);
      return this;
    }

    /**
     * Sets the model to use for requests.
     *
     * @param model the model identifier to use for requests (e.g. {@code gpt-4o-mini})
     * @return this builder
     */
    public Builder model(String model) {
      endpointBuilder.model(model);
      return this;
    }

    /**
     * Sets the declared capabilities of the endpoint/model.
     *
     * @param capabilities the declared capabilities of the endpoint/model
     * @return this builder
     */
    public Builder capabilities(AiCapabilities capabilities) {
      this.capabilities = capabilities;
      return this;
    }

    /**
     * Builds a new {@link AiClient} instance with the configured settings.
     *
     * @return a new {@link AiClient} instance
     */
    public AiClient build() {
      return AiClient.of(endpointBuilder.build(), capabilities);
    }
  }
}
