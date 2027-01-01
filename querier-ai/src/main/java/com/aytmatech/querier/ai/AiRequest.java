package com.aytmatech.querier.ai;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Normalised request sent to an {@link AiClient}.
 *
 * <p>This model is provider-neutral. {@link com.aytmatech.querier.ai.client.OpenAiCompatibleClient}
 * translates it to the OpenAI-style JSON payload before transmission.
 *
 * <h2>Native Function Calling</h2>
 *
 * <p>When {@link #tools()} is non-empty the request uses the native function-calling protocol:
 *
 * <ul>
 *   <li>Tool definitions are sent as the {@code tools} array — not embedded in the system prompt.
 *   <li>The LLM responds with {@code tool_calls} in the assistant message; use {@link
 *       Message#toolCalls} to inject that decision back into the conversation.
 *   <li>Tool execution results go back as {@link Message#toolResult} messages carrying the matching
 *       {@code tool_call_id}.
 *   <li>{@link #structuredOutput()} / {@link #jsonSchema()} must NOT be set when {@code tools} is
 *       non-empty — the two features are mutually exclusive on OpenAI-compatible endpoints.
 * </ul>
 */
public final class AiRequest {

  /** System role constant for chat messages. */
  public static final String ROLE_SYSTEM = "system";

  /** User role constant for chat messages. */
  public static final String ROLE_USER = "user";

  /** Assistant role constant for chat messages. */
  public static final String ROLE_ASSISTANT = "assistant";

  /**
   * Role for tool-execution result messages. Only valid when the preceding assistant message
   * carried a {@code tool_calls} array; every tool call ID in that array must receive a matching
   * {@code tool} message before the next LLM call.
   */
  public static final String ROLE_TOOL = "tool";

  private final String model;
  private final List<Message> messages;
  private final Double temperature;
  private final Integer maxTokens;
  private final boolean structuredOutput;
  private final String jsonSchema;

  /** Tool definitions for native function calling. Empty list = text-based flow. */
  private final List<Tool> tools;

  /**
   * Controls whether the LLM may issue multiple tool calls in a single response. {@code null} uses
   * the endpoint default (true). Set to {@code false} to force sequential tool calls — mapped to
   * {@code "parallel_tool_calls": false} in the request.
   */
  private final boolean parallelToolCalls;

  private AiRequest(Builder b) {
    this.model = b.model;
    this.messages = Collections.unmodifiableList(new ArrayList<>(b.messages));
    this.temperature = b.temperature;
    this.maxTokens = b.maxTokens;
    this.structuredOutput = b.structuredOutput;
    this.jsonSchema = b.jsonSchema;
    this.tools = Collections.unmodifiableList(new ArrayList<>(b.tools));
    this.parallelToolCalls = b.parallelToolCalls;
  }

  /**
   * Creates a new {@link Builder} for constructing an {@link AiRequest} instance.
   *
   * @return a new {@link Builder} for constructing an {@link AiRequest} instance
   */
  public static Builder builder() {
    return new Builder();
  }

  /**
   * Model name to use for the request.
   *
   * @return Overrides the model for this request; when {@code null} the client uses the model
   *     configured on {@link AiEndpoint}.
   */
  public String model() {
    return model;
  }

  /**
   * List of messages in the conversation. The first message is typically a system message, followed
   * by user and assistant messages.
   *
   * @return The list of messages in the conversation, in order. The first message is usually a
   *     system message, followed by alternating user and assistant messages.
   */
  public List<Message> messages() {
    return messages;
  }

  /**
   * Sampling temperature to use, between 0 and 2. Higher values like 0.8 will make the output more
   * random, while lower values like 0.2 will make it more focused and deterministic.
   *
   * @return Sampling temperature, e.g. {@code 0.0} for deterministic output. May be {@code null}.
   */
  public Double temperature() {
    return temperature;
  }

  /**
   * Max tokens to generate. May be {@code null} to use the default configured on the endpoint.
   *
   * @return Maximum output tokens. May be {@code null} to use the endpoint default.
   */
  public Integer maxTokens() {
    return maxTokens;
  }

  /**
   * Structured output flag. If {@code true}, the client will request structured output from the
   * model, e.g. JSON-schema-constrained output.
   *
   * @return Whether to request structured JSON output from the endpoint.
   */
  public boolean structuredOutput() {
    return structuredOutput;
  }

  /**
   * JSON schema to constrain the output when {@link #structuredOutput()} is {@code true}. May be
   * {@code null} to use the endpoint default.
   *
   * @return JSON schema string constraining the response when {@link #structuredOutput()} is {@code
   *     true}. May be {@code null} when using basic JSON mode without a schema.
   */
  public String jsonSchema() {
    return jsonSchema;
  }

  /**
   * Tool definitions to send as the {@code tools} array. Empty when not using native tool calling.
   *
   * @return List of tool definitions for native function calling. Empty list indicates text-based
   *     flow.
   */
  public List<Tool> tools() {
    return tools;
  }

  /**
   * Controls whether the LLM may issue multiple tool calls in a single response.
   *
   * @return Whether the LLM may issue multiple tool calls in a single response. {@code null} uses
   *     the endpoint default (true). Set to {@code false} to force sequential tool calls.
   */
  public Boolean parallelToolCalls() {
    return parallelToolCalls;
  }

  /**
   * A tool definition sent to the LLM in the {@code tools} array. The LLM uses this to decide which
   * function(s) to call and with what arguments.
   *
   * @param name unique tool name; must match {@code [a-zA-Z0-9_-]+} for LLM compatibility
   * @param description what the tool does; used by the LLM for routing decisions
   * @param parametersJsonSchema JSON Schema {@code object} describing the tool's parameters
   */
  public record Tool(String name, String description, String parametersJsonSchema) {
    /**
     * Tool constructor.
     *
     * @param name unique tool name; must match {@code [a-zA-Z0-9_-]+} for LLM compatibility
     * @param description what the tool does; used by the LLM for routing decisions
     * @param parametersJsonSchema JSON Schema {@code object} describing the tool's parameters
     */
    public Tool {
      Objects.requireNonNull(name, "name");
      Objects.requireNonNull(description, "description");
      Objects.requireNonNull(parametersJsonSchema, "parametersJsonSchema");
    }
  }

  /**
   * A single conversation message. Supports four distinct forms:
   *
   * <ol>
   *   <li>Regular text message — created with the public constructor or the builder's {@code
   *       systemMessage}/{@code userMessage}/{@code assistantMessage} helpers.
   *   <li>Assistant tool-call decision — created with {@link #toolCalls(List)}; carries the LLM's
   *       decision to call one or more tools, including a unique {@code tool_call_id} per call.
   *   <li>Tool execution result — created with {@link #toolResult(String, String)}; carries the
   *       result of executing one tool, matched to the LLM's decision by {@code tool_call_id}.
   *   <li>Legacy text message — the existing {@code (role, content)} constructor is preserved for
   *       all non-agent flows (dispatch, dashboard, orchestrator text protocol).
   * </ol>
   */
  public static final class Message {

    private final String role;
    private final String content;
    private final String toolCallId;
    private final List<ToolCallSpec> toolCalls;

    /**
     * Creates a regular text message. Backward-compatible constructor used throughout the non-agent
     * flows.
     *
     * @param role one of {@link AiRequest#ROLE_SYSTEM}, {@link AiRequest#ROLE_USER}, {@link
     *     AiRequest#ROLE_ASSISTANT}
     * @param content the message text
     */
    public Message(String role, String content) {
      this(role, content, null, null);
    }

    private Message(String role, String content, String toolCallId, List<ToolCallSpec> toolCalls) {
      this.role = Objects.requireNonNull(role, "role");
      this.content = content;
      this.toolCallId = toolCallId;
      this.toolCalls = toolCalls != null ? List.copyOf(toolCalls) : List.of();
    }

    /**
     * Creates an assistant message representing the LLM's decision to call one or more tools. The
     * {@code content} field is {@code null} in this form, as defined by the OpenAI spec.
     *
     * @param calls one or more tool calls the LLM decided to make
     * @return a tool-call decision message with {@code role: "assistant"}
     */
    public static Message toolCalls(List<ToolCallSpec> calls) {
      Objects.requireNonNull(calls, "calls");
      if (calls.isEmpty()) throw new IllegalArgumentException("At least one tool call is required");
      return new Message(ROLE_ASSISTANT, null, null, calls);
    }

    /**
     * Creates a tool-result message carrying the execution output for one tool call. The {@code
     * toolCallId} must match the {@code id} from the preceding assistant tool-call message.
     *
     * @param toolCallId the ID from the LLM's tool-call decision that this result answers
     * @param content the serialised tool execution result (typically JSON)
     * @return a result message with {@code role: "tool"}
     */
    public static Message toolResult(String toolCallId, String content) {
      Objects.requireNonNull(toolCallId, "toolCallId");
      Objects.requireNonNull(content, "content");
      return new Message(ROLE_TOOL, content, toolCallId, null);
    }

    /**
     * Message's role, one of {@link AiRequest#ROLE_SYSTEM}, {@link AiRequest#ROLE_USER}, {@link
     * AiRequest#ROLE_ASSISTANT}, or {@link AiRequest#ROLE_TOOL}.
     *
     * @return the role of the message, one of {@link AiRequest#ROLE_SYSTEM}, {@link
     *     AiRequest#ROLE_USER}, {@link AiRequest#ROLE_ASSISTANT}, or {@link AiRequest#ROLE_TOOL}
     */
    public String role() {
      return role;
    }

    /**
     * Message text. {@code null} for tool-call decision messages.
     *
     * @return Message text. {@code null} for tool-call decision messages.
     */
    public String content() {
      return content;
    }

    /**
     * The tool call ID this result message is responding to. Present only on {@link
     * AiRequest#ROLE_TOOL} messages created via {@link #toolResult}.
     *
     * @return The tool call ID this result message is responding to. Present only on {@link
     *     AiRequest#ROLE_TOOL} messages created via {@link #toolResult}.
     */
    public Optional<String> toolCallId() {
      return Optional.ofNullable(toolCallId);
    }

    /**
     * The tool calls the LLM decided to make. Non-empty only for assistant messages created via
     * {@link #toolCalls}.
     *
     * @return The tool calls the LLM decided to make. Non-empty only for assistant messages created
     *     via {@link #toolCalls}.
     */
    public List<ToolCallSpec> toolCalls() {
      return toolCalls;
    }

    /**
     * Whether this is an assistant message carrying tool-call decisions (not a plain text reply).
     *
     * @return Whether this is an assistant message carrying tool-call decisions (not a plain text
     *     reply).
     */
    public boolean isToolCallMessage() {
      return !toolCalls.isEmpty();
    }

    /**
     * Whether this is a tool-result message ({@code role: "tool"} with a tool call ID).
     *
     * @return Whether this is a tool-result message ({@code role: "tool"} with a tool call ID).
     */
    public boolean isToolResultMessage() {
      return ROLE_TOOL.equals(role) && toolCallId != null;
    }

    /**
     * One tool-call decision made by the LLM within an assistant message.
     *
     * @param id unique call ID generated by the LLM; must be echoed back in the matching tool
     *     result message
     * @param functionName the name of the tool the LLM chose to call
     * @param argumentsJson the tool arguments as a raw JSON object string (e.g. {@code
     *     "{\"limit\":5}"})
     */
    public record ToolCallSpec(String id, String functionName, String argumentsJson) {
      /**
       * Tool Call Spec constructor.
       *
       * @param id unique call ID generated by the LLM; must be echoed back in the matching tool
       *     result message
       * @param functionName the name of the tool the LLM chose to call
       * @param argumentsJson the tool arguments as a raw JSON object string (e.g. {@code
       *     "{\"limit\":5}"})
       */
      public ToolCallSpec {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(functionName, "functionName");
        Objects.requireNonNull(argumentsJson, "argumentsJson");
      }
    }
  }

  /** Builder for {@link AiRequest}. */
  public static final class Builder {

    private String model;
    private final List<Message> messages = new ArrayList<>();
    private Double temperature;
    private Integer maxTokens;
    private boolean structuredOutput;
    private String jsonSchema;
    private final List<Tool> tools = new ArrayList<>();
    private boolean parallelToolCalls;

    private Builder() {}

    /**
     * Sets the model for this request. If not set, the client will use the model configured on
     * {@link AiEndpoint}.
     *
     * @param model model name to use for this request; when {@code null} the client uses the model
     *     configured on {@link AiEndpoint}.
     * @return this builder
     */
    public Builder model(String model) {
      this.model = model;
      return this;
    }

    /**
     * Adds a message to the conversation.
     *
     * @param content message text
     * @return this builder
     */
    public Builder systemMessage(String content) {
      messages.add(new Message(ROLE_SYSTEM, content));
      return this;
    }

    /**
     * Adds a user message to the conversation.
     *
     * @param content message text
     * @return this builder
     */
    public Builder userMessage(String content) {
      messages.add(new Message(ROLE_USER, content));
      return this;
    }

    /**
     * Adds an assistant message to the conversation.
     *
     * @param content message text
     * @return this builder
     */
    public Builder assistantMessage(String content) {
      messages.add(new Message(ROLE_ASSISTANT, content));
      return this;
    }

    /**
     * Adds a message with the given role and content.
     *
     * @param role one of {@link #ROLE_SYSTEM}, {@link #ROLE_USER}, or {@link #ROLE_ASSISTANT}
     * @param content message text
     * @return this builder
     */
    public Builder message(String role, String content) {
      messages.add(new Message(role, content));
      return this;
    }

    /**
     * Adds a fully-constructed {@link Message} to the conversation history. Use this when appending
     * tool-call or tool-result messages built via the static factory methods.
     *
     * @param msg the message to add; must not be null
     * @return this builder
     */
    public Builder message(Message msg) {
      Objects.requireNonNull(msg, "msg");
      messages.add(msg);
      return this;
    }

    /**
     * Sets the temperature for this request. If not set, the client will use the temperature
     * configured on {@link AiEndpoint}.
     *
     * @param temperature the temperature to use for this request; when {@code null} the client uses
     *     the default temperature configured on {@link AiEndpoint}.
     * @return this builder
     */
    public Builder temperature(Double temperature) {
      this.temperature = temperature;
      return this;
    }

    /**
     * Sets the maximum number of output tokens for the request.
     *
     * @param maxTokens maximum output tokens
     * @return this builder
     */
    public Builder maxTokens(Integer maxTokens) {
      this.maxTokens = maxTokens;
      return this;
    }

    /**
     * Enables structured JSON output mode (response_format). Must NOT be set when {@link
     * #tools(List)} is used — the two features are mutually exclusive.
     *
     * @param structuredOutput whether to request structured JSON output from the endpoint
     * @return this builder
     */
    public Builder structuredOutput(boolean structuredOutput) {
      this.structuredOutput = structuredOutput;
      return this;
    }

    /**
     * Sets the JSON schema string constraining the response when {@link #structuredOutput()} is
     * {@code true}.
     *
     * @param jsonSchema JSON schema string constraining the response when {@link
     *     #structuredOutput()} is {@code true}
     * @return this builder
     */
    public Builder jsonSchema(String jsonSchema) {
      this.jsonSchema = jsonSchema;
      return this;
    }

    /**
     * Sets the tool definitions for native function calling. When non-empty, the client sends the
     * {@code tools} array and must NOT send {@code response_format}. The LLM will respond with
     * {@code tool_calls} in its assistant message instead of plain text.
     *
     * @param tools tool definitions; replaces any previously set list
     * @return this builder
     */
    public Builder tools(List<Tool> tools) {
      Objects.requireNonNull(tools, "tools");
      this.tools.clear();
      this.tools.addAll(tools);
      return this;
    }

    /**
     * Controls parallel tool calls. {@code null} keeps the endpoint default. Set to {@code false}
     * when {@code OrchestratorGraphNode.allowParallel()} is false.
     *
     * @param parallelToolCalls whether to allow parallel tool calls; {@code null} keeps the
     *     endpoint default
     * @return this builder
     */
    public Builder parallelToolCalls(boolean parallelToolCalls) {
      this.parallelToolCalls = parallelToolCalls;
      return this;
    }

    /**
     * Builds the {@link AiRequest} instance.
     *
     * @return a new {@link AiRequest} instance built from the current state of this builder
     */
    public AiRequest build() {
      if (messages.isEmpty()) throw new IllegalStateException("At least one message is required");
      return new AiRequest(this);
    }
  }
}
