package com.aytmatech.querier.ai;

import com.aytmatech.querier.ai.agent.AgentLoop;
import com.aytmatech.querier.ai.agent.AgentRequest;
import com.aytmatech.querier.ai.agent.AgentResult;
import com.aytmatech.querier.ai.analytics.DashboardPlan;
import com.aytmatech.querier.ai.analytics.DashboardPlanCompiler;
import com.aytmatech.querier.ai.analytics.DashboardPlanValidator;
import com.aytmatech.querier.ai.analytics.DashboardResult;
import com.aytmatech.querier.ai.analytics.WidgetPlan;
import com.aytmatech.querier.ai.dispatch.DashboardDispatchRequest;
import com.aytmatech.querier.ai.dispatch.DashboardDispatchResult;
import com.aytmatech.querier.ai.dispatch.DispatchRequest;
import com.aytmatech.querier.ai.dispatch.DispatchResult;
import com.aytmatech.querier.ai.dispatch.QueryDispatcher;
import com.aytmatech.querier.ai.graph.AgentGraphRequest;
import com.aytmatech.querier.ai.graph.AgentGraphResult;
import com.aytmatech.querier.ai.graph.GraphExecutor;
import com.aytmatech.querier.ai.query.QueryRequest;
import com.aytmatech.querier.ai.query.QueryResult;
import com.aytmatech.querier.ai.retry.RetryPolicy;
import com.aytmatech.querier.ai.sql.SqlSchemaValidator;
import com.aytmatech.querier.ai.sql.SqlToSelectParser;
import com.aytmatech.querier.ai.util.JsontUtils;
import com.aytmatech.querier.dashboard.ChartDataset;
import com.aytmatech.querier.dashboard.ChartType;
import com.aytmatech.querier.dashboard.Dashboard;
import com.aytmatech.querier.dashboard.DashboardLayout;
import com.aytmatech.querier.dashboard.DashboardWidget;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.stream.Collectors;

/**
 * Primary entry point for all Querier AI features.
 *
 * <h2>Query-Dispatch (recommended)</h2>
 *
 * <p>The developer defines named, type-safe query tools using {@link
 * com.aytmatech.querier.ai.catalog.QuerierTool}-annotated methods. The LLM selects which tool to
 * invoke and supplies parameter values — it never generates SQL. This approach is deterministic,
 * auditable, and suitable for stable AI deployments.
 *
 * <ul>
 *   <li>{@link #dispatch(DispatchRequest)} — single-turn: LLM selects one tool and supplies args.
 *   <li>{@link #agent(AgentRequest)} — multi-turn: LLM calls tools in sequence, feeds results back,
 *       then synthesises a final answer.
 *   <li>{@link #dashboard(DashboardDispatchRequest)} — LLM selects widget query tools and proposes
 *       chart metadata; no SQL generation.
 * </ul>
 *
 * <h2>Configuration</h2>
 *
 * <pre>{@code
 * AiClient client = AiClient.builder()
 *     .apiKey(System.getenv("QUERIER_AI_API_KEY"))
 *     .baseUrl(System.getenv("QUERIER_AI_BASE_URL"))
 *     .model(System.getenv("QUERIER_AI_MODEL"))
 *     .build();
 *
 * QuerierAi ai = QuerierAi.builder()
 *     .client(client)
 *     .retryPolicy(RetryPolicy.ofMaxAttempts(2))
 *     .build();
 * }</pre>
 *
 * <ul>
 *   <li>{@link #dispatch(DispatchRequest)} — single-turn synchronous dispatch.
 *   <li>{@link #dispatchAsync(DispatchRequest)} — single-turn asynchronous dispatch.
 *   <li>{@link #agent(AgentRequest)} — multi-turn synchronous agent loop.
 *   <li>{@link #agentAsync(AgentRequest)} — multi-turn asynchronous agent loop.
 *   <li>{@link #dashboard(DashboardDispatchRequest)} — synchronous dashboard dispatch.
 *   <li>{@link #dashboardAsync(DashboardDispatchRequest)} — asynchronous dashboard dispatch.
 *   <li>{@link #runGraph(AgentGraphRequest)} — synchronous multi-agent graph execution.
 *   <li>{@link #runGraphAsync(AgentGraphRequest)} — asynchronous multi-agent graph execution.
 * </ul>
 */
public final class QuerierAi {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static final String DISPATCH_SYSTEM_PROMPT =
      """
          You are a query dispatcher for a data application.

          TASK: Given the user's request, select exactly ONE query tool and provide its arguments.

          RULES:
          1. Select the single tool that best answers the request.
          2. Provide all required arguments with correct types.
          3. For date parameters use ISO-8601 format, e.g. "2024-01-01".
          4. If no tool fits the request, set "no_match": true and explain in "note".
          5. Return ONLY the JSON object — no markdown, no code blocks, no explanation.

          Response format:
          {"tool":"<name>","arguments":{<param:value,...>},"no_match":false,"note":null}

          No-match response:
          {"tool":null,"arguments":{},"no_match":true,"note":"<reason>"}

          AVAILABLE TOOLS:
          """;

  private static final String DISPATCH_RESPONSE_JSON_SCHEMA =
      """
          {
            "type": "object",
            "properties": {
              "tool":      { "type": ["string", "null"] },
              "arguments": { "type": "object" },
              "no_match":  { "type": "boolean" },
              "note":      { "type": ["string", "null"] }
            },
            "required": ["tool", "arguments", "no_match", "note"],
            "additionalProperties": false
          }
          """;

  private static final String DASHBOARD_DISPATCH_SYSTEM_PROMPT =
      """
          You are a dashboard planner for a data application.

          TASK: Given a dashboard description, select which widget query tools to use, supply their \
          arguments, and specify chart types and layout.

          RULES:
          1. Each widget MUST reference a tool from AVAILABLE WIDGET TOOLS by exact name.
          2. Supply all required arguments for each tool.
          3. labelColumn must match a column alias the tool query will return.
          4. datasets[].column must match a column alias the tool query will return.
          5. If no suitable tools exist, set "no_match": true.
          6. Return ONLY the JSON object — no markdown, no code blocks, no explanation.

          AVAILABLE CHART TYPES: chartTypesArray
          AVAILABLE LAYOUTS:     dashboardLayoutArray

          AVAILABLE WIDGET TOOLS:
          """;

  private static final String DASHBOARD_DISPATCH_RESPONSE_JSON_SCHEMA =
      """
          {
            "type": "object",
            "properties": {
              "title":    { "type": "string" },
              "layout":   { "type": "string", "enum": dashboardLayoutArray },
              "no_match": { "type": "boolean" },
              "note":     { "type": ["string", "null"] },
              "widgets": {
                "type": "array",
                "items": {
                  "type": "object",
                  "properties": {
                    "tool":        { "type": "string" },
                    "arguments":   { "type": "object" },
                    "title":       { "type": "string" },
                    "chartType":   { "type": "string", "enum": chartTypesArray },
                    "labelColumn": { "type": "string" },
                    "datasets": {
                      "type": "array",
                      "items": {
                        "type": "object",
                        "properties": {
                          "column": { "type": "string" },
                          "label":  { "type": "string" }
                        },
                        "required": ["column", "label"],
                        "additionalProperties": false
                      }
                    }
                  },
                  "required": ["tool","arguments","title","chartType","labelColumn","datasets"],
                  "additionalProperties": false
                }
              }
            },
            "required": ["title", "layout", "no_match", "note", "widgets"],
            "additionalProperties": false
          }
          """
          .replace(
              "dashboardLayoutArray",
              Arrays.stream(DashboardLayout.values())
                  .map(DashboardLayout::name)
                  .collect(Collectors.joining("\", \"", "[\"", "\"]")))
          .replace(
              "chartTypesArray",
              Arrays.stream(ChartType.values())
                  .map(ChartType::name)
                  .collect(Collectors.joining("\", \"", "[\"", "\"]")));

  /**
   * @deprecated since 2.1.0
   */
  @Deprecated(since = "2.1.0")
  private static final String QUERY_SQL_SYSTEM_PROMPT =
      """
          You are a SQL generation assistant for a Java application using a database.

          YOUR ONLY JOB: Write a single valid SQL SELECT statement that answers the user's question.

          STRICT RULES — violating any rule will cause the query to fail:
          1. Use ONLY the tables and columns listed in the "Available schema" section below.
          2. NEVER invent table names or column names not listed in the schema.
          3. Use the exact table names and column names from the schema (case-sensitive).
          4. You MAY use table aliases (e.g. "orders o") but the actual table names must match the schema.
          5. For date arithmetic, use standard SQL: current_date - interval '30 days'.
          6. For window functions, CTEs, subqueries — write normal SQL.
          7. ALWAYS return a JSON object in this exact format and nothing else:
             {"sql": "<your complete SQL here>", "ambiguous": false, "ambiguityNote": null}
          8. If the request cannot be answered with the available schema, set ambiguous=true.
          9. No markdown, no code blocks, no explanation — ONLY the JSON object.

          EXAMPLE RESPONSE:
          {"sql": "SELECT c.name, SUM(o.total) AS revenue FROM customers c JOIN orders o ON c.id = o.customer_id GROUP BY c.name ORDER BY revenue DESC LIMIT 10", "ambiguous": false, "ambiguityNote": null}
          """;

  /**
   * @deprecated since 2.1.0
   */
  @Deprecated(since = "2.1.0")
  private static final String QUERY_SQL_RESPONSE_JSON_SCHEMA =
      """
          {
            "type": "object",
            "properties": {
              "sql": {
                "type": "string",
                "description": "The complete SQL query generated to satisfy the user's request."
              },
              "ambiguous": {
                "type": "boolean",
                "description": "True if the user's request contains ambiguity that could affect the generated SQL; otherwise false."
              },
              "ambiguityNote": {
                "type": ["string", "null"],
                "description": "Explain the ambiguity when ambiguous is true. Return null when ambiguous is false."
              }
            },
            "required": ["sql", "ambiguous", "ambiguityNote"],
            "additionalProperties": false
          }
          """;

  @Deprecated(since = "2.1.0")
  private static final String DASHBOARD_SQL_SYSTEM_PROMPT =
      """
          You are a dashboard SQL generation assistant for a Java application.

          YOUR JOB: Given a dashboard description, produce a JSON dashboard plan where each widget
          has a SQL SELECT statement for its data.

          STRICT RULES:
          1. Use ONLY the tables and columns listed in the "Available schema" section below.
          2. NEVER invent table names or column names.
          3. Use exact table/column names from the schema.
          4. Each widget's sql must be a complete, valid SELECT statement.
          5. Choose chartType from: chartTypesArray.
          6. Choose layout from: dashboardLayoutArray.
          7. labelColumn is the column alias used as the X-axis / category label.
          8. Return ONLY this JSON format, nothing else:
          {
            "title": "Dashboard Title",
            "layout": "GRID_2_COLS",
            "widgets": [
              {
                "title": "Widget Title",
                "chartType": "BAR",
                "labelColumn": "column_alias",
                "sql": "SELECT ...",
                "datasets": [{"column": "alias", "label": "Legend Label"}]
              }
            ]
          }
          9. No markdown, no code blocks — ONLY the JSON object.
          """
          .replace(
              "chartTypesArray",
              Arrays.stream(ChartType.values())
                  .map(ChartType::name)
                  .collect(Collectors.joining("\", \"", "[\"", "\"]")))
          .replace(
              "dashboardLayoutArray",
              Arrays.stream(DashboardLayout.values())
                  .map(DashboardLayout::name)
                  .collect(Collectors.joining("\", \"", "[\"", "\"]")));

  @Deprecated(since = "2.1.0")
  private static final String DASHBOARD_SQL_RESPONSE_JSON_SCHEMA =
      ("""
      {
        "type": "object",
        "properties": {
          "title": { "type": "string" },
          "layout": { "type": "string", "enum": dashboardLayoutArray },
          "widgets": {
            "type": "array",
            "items": {
              "type": "object",
              "properties": {
                "title":       { "type": "string" },
                "chartType":   { "type": "string", "enum": chartTypesArray },
                "labelColumn": { "type": "string" },
                "sql":         { "type": "string" },
                "datasets": {
                  "type": "array",
                  "items": {
                    "type": "object",
                    "properties": {
                      "column": { "type": "string" },
                      "label":  { "type": "string" }
                    },
                    "required": ["column", "label"],
                    "additionalProperties": false
                  }
                }
              },
              "required": ["title","chartType","labelColumn","sql","datasets"],
              "additionalProperties": false
            }
          }
        },
        "required": ["title", "layout", "widgets"],
        "additionalProperties": false
      }
      """)
          .replace(
              "dashboardLayoutArray",
              Arrays.stream(DashboardLayout.values())
                  .map(DashboardLayout::name)
                  .collect(Collectors.joining("\", \"", "[\"", "\"]")))
          .replace(
              "chartTypesArray",
              Arrays.stream(ChartType.values())
                  .map(ChartType::name)
                  .collect(Collectors.joining("\", \"", "[\"", "\"]")));

  private final AiClient client;
  private final RetryPolicy retryPolicy;

  private QuerierAi(Builder b) {
    this.client = Objects.requireNonNull(b.client, "client must not be null");
    this.retryPolicy = b.retryPolicy != null ? b.retryPolicy : RetryPolicy.disabled();
  }

  /**
   * Creates a new {@link Builder}.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  /**
   * Runs a developer-defined multi-agent graph synchronously.
   *
   * <p>The execution topology is fully expressed by the {@link
   * com.aytmatech.querier.ai.graph.AgentGraph}: nodes declare what each agent does; edges declare
   * execution dependencies. The scheduler derives parallelism and sequencing automatically — nodes
   * whose predecessors have all completed run concurrently via {@link
   * java.util.concurrent.CompletableFuture}.
   *
   * <p>The {@link com.aytmatech.querier.ai.graph.AgentGraph} is immutable and reusable; build it
   * once at application startup and pass it on every request via {@link
   * com.aytmatech.querier.ai.graph.AgentGraphRequest}.
   *
   * @param request the graph execution request containing the topology and configuration
   * @return an {@link com.aytmatech.querier.ai.graph.AgentGraphResult}; always non-null
   * @throws NullPointerException if {@code request} is null
   */
  public AgentGraphResult runGraph(AgentGraphRequest request) {
    Objects.requireNonNull(request, "request must not be null");
    return new GraphExecutor(client, retryPolicy).runAsync(request).join();
  }

  /**
   * Runs a developer-defined multi-agent graph asynchronously.
   *
   * <p>Returns immediately with a {@link java.util.concurrent.CompletableFuture}. Graph execution
   * proceeds on {@link java.util.concurrent.ForkJoinPool#commonPool()}. Any configured {@link
   * com.aytmatech.querier.ai.graph.AgentGraphEventListener} receives events on pool threads —
   * listener implementations must be thread-safe and non-blocking.
   *
   * <p>To use a custom executor:
   *
   * <pre>{@code
   * CompletableFuture<AgentGraphResult> future =
   *     CompletableFuture.supplyAsync(() -> ai.runGraph(request), myExecutor);
   * }</pre>
   *
   * @param request the graph execution request
   * @return a future that completes with the graph result; never null
   * @throws NullPointerException if {@code request} is null
   */
  public CompletableFuture<AgentGraphResult> runGraphAsync(AgentGraphRequest request) {
    Objects.requireNonNull(request, "request must not be null");
    return new GraphExecutor(client, retryPolicy).runAsync(request);
  }

  /**
   * Dispatches a natural-language prompt to a developer-defined query tool.
   *
   * <p>Single-turn, deterministic: the LLM selects the most appropriate tool from {@link
   * com.aytmatech.querier.ai.catalog.QueryCatalog} and supplies parameter values. Querier invokes
   * the tool's method and returns the resulting {@link com.aytmatech.querier.Select} — no SQL is
   * generated by the LLM.
   *
   * @param request the dispatch request containing the prompt and catalog
   * @return a {@link DispatchResult}; always non-null; call {@link DispatchResult#isValid()} before
   *     using {@link DispatchResult#query()}
   */
  public DispatchResult dispatch(DispatchRequest request) {
    Objects.requireNonNull(request, "request must not be null");

    String systemPrompt =
        DISPATCH_SYSTEM_PROMPT
            + AgentLoop.formatToolDefinitions(request.catalog().toolDefinitions());

    AiRequest aiRequest =
        AiRequest.builder()
            .systemMessage(systemPrompt)
            .userMessage(request.prompt())
            .temperature(request.temperature() != null ? request.temperature() : 0.0)
            .model(validModel(request.model()))
            .maxTokens(request.maxTokens())
            .structuredOutput(true)
            .jsonSchema(DISPATCH_RESPONSE_JSON_SCHEMA)
            .build();

    AiResponse response = client.send(aiRequest);
    DispatchResult result =
        QueryDispatcher.fromLlmResponse(
            response.structuredContent(), request.prompt(), request.catalog());

    if (!result.isValid() && retryPolicy.isEnabled()) {
      for (int attempt = 0; attempt < retryPolicy.maxAttempts() && !result.isValid(); attempt++) {
        String correctionMsg =
            request.prompt()
                + "\n\nCorrection needed. Issues with your previous response:\n"
                + formatIssues(result.issues())
                + "\nReturn a corrected JSON response.";

        AiRequest correctionRequest =
            AiRequest.builder()
                .systemMessage(systemPrompt)
                .userMessage(correctionMsg)
                .temperature(request.temperature() != null ? request.temperature() : 0.0)
                .model(validModel(request.model()))
                .maxTokens(request.maxTokens())
                .structuredOutput(true)
                .jsonSchema(DISPATCH_RESPONSE_JSON_SCHEMA)
                .build();

        AiResponse correctionResponse = client.send(correctionRequest);
        result =
            QueryDispatcher.fromLlmResponse(
                correctionResponse.structuredContent(), request.prompt(), request.catalog());
      }
    }

    return result;
  }

  /**
   * Dispatches a natural-language prompt to a developer-defined query tool asynchronously.
   *
   * <p>Identical semantics to {@link #dispatch(DispatchRequest)} but non-blocking: the LLM call
   * uses {@link AiClient#sendAsync} so no pool thread is held idle during network I/O. Retry
   * correction calls (when {@link RetryPolicy} is enabled) are also fully non-blocking.
   *
   * <p>The returned future never completes exceptionally — all transport and parse failures are
   * captured as {@link DispatchResult#issues()}.
   *
   * @param request the dispatch request containing the prompt and catalog
   * @return a future that completes with the dispatch result; never null, never completes
   *     exceptionally
   * @throws NullPointerException if {@code request} is null
   */
  public CompletableFuture<DispatchResult> dispatchAsync(DispatchRequest request) {
    Objects.requireNonNull(request, "request must not be null");

    String systemPrompt =
        DISPATCH_SYSTEM_PROMPT
            + AgentLoop.formatToolDefinitions(request.catalog().toolDefinitions());

    AiRequest aiRequest =
        AiRequest.builder()
            .systemMessage(systemPrompt)
            .userMessage(request.prompt())
            .temperature(request.temperature() != null ? request.temperature() : 0.0)
            .model(validModel(request.model()))
            .maxTokens(request.maxTokens())
            .structuredOutput(true)
            .jsonSchema(DISPATCH_RESPONSE_JSON_SCHEMA)
            .build();

    CompletableFuture<AiResponse> responseFuture;
    try {
      responseFuture = client.sendAsync(aiRequest);
    } catch (Exception e) {
      return CompletableFuture.completedFuture(
          DispatchResult.builder()
              .prompt(request.prompt())
              .issue("LLM call failed: " + e.getMessage())
              .build());
    }

    return responseFuture
        .thenComposeAsync(
            response -> {
              DispatchResult result =
                  QueryDispatcher.fromLlmResponse(
                      response.structuredContent(), request.prompt(), request.catalog());
              return retryDispatchAsync(result, request, systemPrompt, 0);
            })
        .exceptionally(
            ex -> {
              Throwable cause =
                  ex instanceof CompletionException && ex.getCause() != null ? ex.getCause() : ex;
              return DispatchResult.builder()
                  .prompt(request.prompt())
                  .issue("LLM call failed: " + cause.getMessage())
                  .build();
            });
  }

  /**
   * Runs a multi-turn agent session, calling query tools as needed to answer the prompt, then
   * synthesising a final answer.
   *
   * <p>The agent loop invokes {@link com.aytmatech.querier.ai.catalog.QuerierTool}-annotated
   * methods, executes the returned {@link com.aytmatech.querier.Select} via the {@link
   * com.aytmatech.querier.QueryRunner} supplied in the request, feeds the results back to the LLM,
   * and continues until the LLM produces a final answer or {@link AgentRequest#maxTurns()} is
   * reached.
   *
   * @param request the agent request containing prompt, catalog, and runner
   * @return an {@link AgentResult}; always non-null
   */
  public AgentResult agent(AgentRequest request) {
    Objects.requireNonNull(request, "request must not be null");
    return new AgentLoop(client, retryPolicy).run(request);
  }

  /**
   * Runs a multi-turn agent session asynchronously, calling query tools as needed to answer the
   * prompt, then synthesising a final answer.
   *
   * <p>The agent loop invokes {@link com.aytmatech.querier.ai.catalog.QuerierTool}-annotated
   * methods, executes the returned {@link com.aytmatech.querier.Select} via the {@link
   * com.aytmatech.querier.QueryRunner} supplied in the request, feeds the results back to the LLM,
   * and continues until the LLM produces a final answer or {@link AgentRequest#maxTurns()} is
   * reached.
   *
   * @param request the agent request containing prompt, catalog, and runner
   * @return a future that completes with the agent result; never null
   */
  public CompletableFuture<AgentResult> agentAsync(AgentRequest request) {
    Objects.requireNonNull(request, "request must not be null");
    return new AgentLoop(client, retryPolicy).runAsync(request);
  }

  /**
   * Dispatches a dashboard prompt to developer-defined widget query tools.
   *
   * <p>The LLM selects tools from the {@link com.aytmatech.querier.ai.catalog.QueryCatalog},
   * supplies their arguments, and proposes chart types and layout. Querier invokes each selected
   * tool and assembles a {@link Dashboard} — no SQL is generated by the LLM.
   *
   * @param request the dashboard dispatch request containing prompt and catalog
   * @return a {@link DashboardDispatchResult}; always non-null
   */
  public DashboardDispatchResult dashboard(DashboardDispatchRequest request) {
    Objects.requireNonNull(request, "request must not be null");

    DashboardDispatchResult.Builder result =
        DashboardDispatchResult.builder().prompt(request.prompt());

    String systemPrompt =
        DASHBOARD_DISPATCH_SYSTEM_PROMPT
            + AgentLoop.formatToolDefinitions(request.catalog().toolDefinitions());

    AiRequest aiRequest =
        AiRequest.builder()
            .systemMessage(systemPrompt)
            .userMessage(request.prompt())
            .temperature(request.temperature() != null ? request.temperature() : 0.0)
            .model(validModel(request.model()))
            .maxTokens(request.maxTokens())
            .structuredOutput(true)
            .jsonSchema(DASHBOARD_DISPATCH_RESPONSE_JSON_SCHEMA)
            .build();

    AiResponse response = client.send(aiRequest);
    return buildDashboardFromResponse(response, request, result, 0);
  }

  /**
   * Dispatches a dashboard prompt to developer-defined widget query tools asynchronously.
   *
   * <p>Identical semantics to {@link #dashboard(DashboardDispatchRequest)} but non-blocking: the
   * LLM call uses {@link AiClient#sendAsync} so no pool thread is held idle during network I/O.
   * Widget validation and retry correction calls are also fully non-blocking.
   *
   * <p>The returned future never completes exceptionally — all failures are captured as {@link
   * DashboardDispatchResult#issues()}.
   *
   * @param request the dashboard dispatch request containing the prompt and catalog
   * @return a future that completes with the dashboard dispatch result; never null, never completes
   *     exceptionally
   * @throws NullPointerException if {@code request} is null
   */
  public CompletableFuture<DashboardDispatchResult> dashboardAsync(
      DashboardDispatchRequest request) {
    Objects.requireNonNull(request, "request must not be null");

    DashboardDispatchResult.Builder result =
        DashboardDispatchResult.builder().prompt(request.prompt());

    String systemPrompt =
        DASHBOARD_DISPATCH_SYSTEM_PROMPT
            + AgentLoop.formatToolDefinitions(request.catalog().toolDefinitions());

    AiRequest aiRequest =
        AiRequest.builder()
            .systemMessage(systemPrompt)
            .userMessage(request.prompt())
            .temperature(request.temperature() != null ? request.temperature() : 0.0)
            .model(validModel(request.model()))
            .maxTokens(request.maxTokens())
            .structuredOutput(true)
            .jsonSchema(DASHBOARD_DISPATCH_RESPONSE_JSON_SCHEMA)
            .build();

    CompletableFuture<AiResponse> responseFuture;
    try {
      responseFuture = client.sendAsync(aiRequest);
    } catch (Exception e) {
      return CompletableFuture.completedFuture(
          result.issue("LLM call failed: " + e.getMessage()).build());
    }

    return responseFuture
        .thenComposeAsync(
            response -> buildDashboardFromResponseAsync(response, request, result, systemPrompt, 0))
        .exceptionally(
            ex -> {
              Throwable cause =
                  ex instanceof CompletionException && ex.getCause() != null ? ex.getCause() : ex;
              return result.issue("LLM call failed: " + cause.getMessage()).build();
            });
  }

  /**
   * Translates a natural-language prompt into a validated Querier {@link
   * com.aytmatech.querier.Select} using LLM-generated SQL.
   *
   * @param request the query request
   * @return the query result
   * @deprecated Since 2.1.0. Use {@link #dispatch(DispatchRequest)} instead. This method generates
   *     SQL via the LLM — a non-deterministic, schema-exposing approach incompatible with security
   *     requirements.
   */
  @Deprecated(since = "2.1.0")
  public QueryResult query(QueryRequest request) {
    QueryResult.Builder result = QueryResult.builder().prompt(request.prompt());

    AiRequest firstRequest = buildSqlRequest(request);
    AiResponse response = client.send(firstRequest);

    AiSqlResponse sqlResponse = parseSqlResponse(response, result);
    if (sqlResponse == null) return result.build();

    if (sqlResponse.isAmbiguous()) {
      sqlResponse.ambiguityNote().ifPresent(result::interpretationNote);
      result.validationIssue(
          "The request was ambiguous and could not be answered. "
              + "See interpretationNote() for details.");
      return result.build();
    }

    String sql = sqlResponse.sql().orElse(null);
    result.rawSql(sql);
    if (sql == null || sql.isBlank()) {
      result.validationIssue("AI returned empty SQL");
      return result.build();
    }

    List<String> issues = SqlSchemaValidator.validate(sql, request.schemaContext());

    if (!issues.isEmpty() && retryPolicy.isEnabled()) {
      for (int attempt = 0; attempt < retryPolicy.maxAttempts() && !issues.isEmpty(); attempt++) {
        AiRequest correctionRequest = buildSqlCorrectionRequest(request, sql, issues);
        AiResponse correctionResponse = client.send(correctionRequest);
        AiSqlResponse corrected = parseSqlResponse(correctionResponse, result);
        if (corrected == null || corrected.isAmbiguous()) break;
        sql = corrected.sql().orElse(sql);
        result.rawSql(sql);
        issues = SqlSchemaValidator.validate(sql, request.schemaContext());
      }
    }

    if (!issues.isEmpty()) {
      issues.forEach(result::validationIssue);
      return result.build();
    }

    result.query(SqlToSelectParser.parse(sql, request.schemaContext()));
    return result.build();
  }

  /**
   * Generates a {@link Dashboard} from a natural-language description using LLM-generated SQL.
   *
   * @param request the query request containing the dashboard description
   * @return the dashboard result
   * @deprecated Since 2.1.0. Use {@link #dashboard(DashboardDispatchRequest)} instead.
   */
  @Deprecated(since = "2.1.0")
  @SuppressWarnings("deprecation")
  public DashboardResult dashboard(QueryRequest request) {
    DashboardResult.Builder result = DashboardResult.builder().prompt(request.prompt());

    AiRequest aiRequest = buildDashboardSqlRequest(request);
    AiResponse response = client.send(aiRequest);

    DashboardPlan plan = parseDashboardPlan(response, result);
    if (plan == null) return result.build();
    result.plan(plan);

    List<String> issues = DashboardPlanValidator.validate(plan, request.schemaContext());

    if (!issues.isEmpty() && retryPolicy.isEnabled()) {
      for (int attempt = 0; attempt < retryPolicy.maxAttempts() && !issues.isEmpty(); attempt++) {
        DashboardResult.Builder retryResult = DashboardResult.builder().prompt(request.prompt());
        AiRequest correctionRequest = buildDashboardSqlCorrectionRequest(request, plan, issues);
        AiResponse correctionResponse = client.send(correctionRequest);

        DashboardPlan correctedPlan = parseDashboardPlan(correctionResponse, retryResult);
        if (correctedPlan == null) return retryResult.build();

        plan = correctedPlan;
        issues = DashboardPlanValidator.validate(plan, request.schemaContext());
      }
      result = DashboardResult.builder().prompt(request.prompt()).plan(plan);
    }

    if (!issues.isEmpty()) {
      DashboardResult.Builder finalResult = result;
      issues.forEach(finalResult::validationIssue);
      return finalResult.build();
    }

    result.dashboard(DashboardPlanCompiler.compile(plan, request.schemaContext()));
    return result.build();
  }

  /**
   * Synchronous dashboard response processor. Delegates all parsing to {@link
   * #parseAndBuildDashboard} and handles correction retries using {@link AiClient#send}. The {@code
   * attempt} counter prevents unbounded recursion when every correction response also contains
   * widget issues.
   */
  private DashboardDispatchResult buildDashboardFromResponse(
      AiResponse response,
      DashboardDispatchRequest request,
      DashboardDispatchResult.Builder result,
      int attempt) {

    String systemPrompt =
        DASHBOARD_DISPATCH_SYSTEM_PROMPT
            + AgentLoop.formatToolDefinitions(request.catalog().toolDefinitions());

    AiRequest correctionRequest = parseAndBuildDashboard(response, request, result, systemPrompt);

    if (correctionRequest == null || attempt >= retryPolicy.maxAttempts()) {
      return result.build();
    }

    AiResponse correctionResponse;
    try {
      correctionResponse = client.send(correctionRequest);
    } catch (Exception e) {
      result.issue("Correction LLM call failed: " + e.getMessage());
      return result.build();
    }

    return buildDashboardFromResponse(
        correctionResponse,
        request,
        DashboardDispatchResult.builder().prompt(request.prompt()),
        attempt + 1);
  }

  /**
   * Async dashboard response processor. Shares all parsing logic with the synchronous path via
   * {@link #parseAndBuildDashboard}; correction retries use {@link AiClient#sendAsync} so no pool
   * thread is held idle waiting for the correction HTTP response.
   */
  private CompletableFuture<DashboardDispatchResult> buildDashboardFromResponseAsync(
      AiResponse response,
      DashboardDispatchRequest request,
      DashboardDispatchResult.Builder result,
      String systemPrompt,
      int attempt) {

    AiRequest correctionRequest = parseAndBuildDashboard(response, request, result, systemPrompt);

    if (correctionRequest == null || attempt >= retryPolicy.maxAttempts()) {
      return CompletableFuture.completedFuture(result.build());
    }

    CompletableFuture<AiResponse> correctionFuture;
    try {
      correctionFuture = client.sendAsync(correctionRequest);
    } catch (Exception e) {
      result.issue("Correction LLM call failed: " + e.getMessage());
      return CompletableFuture.completedFuture(result.build());
    }

    return correctionFuture
        .thenComposeAsync(
            correctionResponse ->
                buildDashboardFromResponseAsync(
                    correctionResponse,
                    request,
                    DashboardDispatchResult.builder().prompt(request.prompt()),
                    systemPrompt,
                    attempt + 1))
        .exceptionally(
            ex -> {
              Throwable cause =
                  ex instanceof CompletionException && ex.getCause() != null ? ex.getCause() : ex;
              return DashboardDispatchResult.builder()
                  .prompt(request.prompt())
                  .issue("Correction LLM call failed: " + cause.getMessage())
                  .build();
            });
  }

  /**
   * Parses an LLM dashboard response and builds all widgets into the provided result builder.
   * Contains no LLM calls — purely synchronous computation shared by both the sync and async
   * dashboard execution paths.
   *
   * <p>Always leaves {@code result} in a fully populated state (success or failure). Additionally
   * returns a correction {@link AiRequest} when widget issues were found <em>and</em> retry is
   * configured; the caller decides whether to actually send it. Returns {@code null} when {@code
   * result} is complete and no retry is needed.
   */
  private AiRequest parseAndBuildDashboard(
      AiResponse response,
      DashboardDispatchRequest request,
      DashboardDispatchResult.Builder result,
      String systemPrompt) {

    String json = response.structuredContent();
    if (json == null || json.isBlank()) {
      result.issue("LLM returned an empty response");
      return null;
    }

    JsonNode root;
    try {
      root = MAPPER.readTree(json);
    } catch (Exception e) {
      result.issue("Failed to parse LLM dashboard response: " + e.getMessage());
      return null;
    }

    if (root.path("no_match").asBoolean(false)) {
      String note = root.path("note").asText(null);
      if (note != null) result.interpretationNote(note);
      result.issue("No suitable widget tools found: " + (note != null ? note : "unspecified"));
      return null;
    }

    String title = root.path("title").asText("Dashboard");
    DashboardLayout layout = resolveLayout(root.path("layout").asText("GRID_2_COLS"));

    List<String> widgetIssues = new ArrayList<>();
    Dashboard.Builder dashBuilder = Dashboard.builder().title(title).layout(layout);

    for (JsonNode wNode : root.path("widgets")) {
      String toolName = wNode.path("tool").asText(null);
      String widgetTitle = wNode.path("title").asText("Chart");

      if (toolName == null || toolName.isBlank()) {
        widgetIssues.add("Widget '" + widgetTitle + "' has no 'tool' field");
        continue;
      }

      Map<String, Object> rawArgs = JsontUtils.jsonNodeToMap(wNode.path("arguments"));
      DispatchResult dispatch =
          QueryDispatcher.invokeWithArgs(toolName, rawArgs, request.catalog());

      if (!dispatch.isValid()) {
        dispatch.issues().forEach(iss -> widgetIssues.add("Widget '" + widgetTitle + "': " + iss));
        continue;
      }

      ChartType chartType = resolveChartType(wNode.path("chartType").asText("BAR"));
      String labelColumn = wNode.path("labelColumn").asText("");

      DashboardWidget.Builder widgetBuilder =
          DashboardWidget.builder()
              .title(widgetTitle)
              .chartType(chartType)
              .query(dispatch.query().orElseThrow())
              .labelColumn(labelColumn);

      for (JsonNode dsNode : wNode.path("datasets")) {
        String col = dsNode.path("column").asText("");
        String label = dsNode.path("label").asText(col);
        widgetBuilder.dataset(ChartDataset.of(col).label(label).build());
      }

      try {
        dashBuilder.addWidget(widgetBuilder.build());
      } catch (IllegalStateException e) {
        widgetIssues.add("Widget '" + widgetTitle + "' is incomplete: " + e.getMessage());
      }
    }

    if (!widgetIssues.isEmpty()) {
      widgetIssues.forEach(result::issue);

      if (retryPolicy.isEnabled()) {
        String correctionMsg =
            request.prompt()
                + "\n\nCorrection needed. Issues with your previous dashboard plan:\n"
                + formatIssues(widgetIssues)
                + "\nReturn a corrected dashboard JSON.";

        return AiRequest.builder()
            .systemMessage(systemPrompt)
            .userMessage(correctionMsg)
            .temperature(request.temperature() != null ? request.temperature() : 0.0)
            .model(validModel(request.model()))
            .maxTokens(request.maxTokens())
            .structuredOutput(true)
            .jsonSchema(DASHBOARD_DISPATCH_RESPONSE_JSON_SCHEMA)
            .build();
      }

      return null;
    }

    try {
      result.dashboard(dashBuilder.build());
    } catch (IllegalStateException e) {
      result.issue("Dashboard could not be built: " + e.getMessage());
    }
    return null;
  }

  /**
   * Async recursive retry helper for {@link #dispatchAsync}. Sends a correction request via {@link
   * AiClient#sendAsync} when the previous result was invalid and retry budget remains. Terminates
   * naturally when the result is valid, retry is disabled, or the attempt ceiling is reached. The
   * returned future never completes exceptionally.
   */
  private CompletableFuture<DispatchResult> retryDispatchAsync(
      DispatchResult previous, DispatchRequest request, String systemPrompt, int attempt) {

    if (previous.isValid() || !retryPolicy.isEnabled() || attempt >= retryPolicy.maxAttempts()) {
      return CompletableFuture.completedFuture(previous);
    }

    String correctionMsg =
        request.prompt()
            + "\n\nCorrection needed. Issues with your previous response:\n"
            + formatIssues(previous.issues())
            + "\nReturn a corrected JSON response.";

    AiRequest correctionRequest =
        AiRequest.builder()
            .systemMessage(systemPrompt)
            .userMessage(correctionMsg)
            .temperature(request.temperature() != null ? request.temperature() : 0.0)
            .model(validModel(request.model()))
            .maxTokens(request.maxTokens())
            .structuredOutput(true)
            .jsonSchema(DISPATCH_RESPONSE_JSON_SCHEMA)
            .build();

    CompletableFuture<AiResponse> correctionFuture;
    try {
      correctionFuture = client.sendAsync(correctionRequest);
    } catch (Exception e) {
      return CompletableFuture.completedFuture(previous);
    }

    return correctionFuture
        .thenComposeAsync(
            correctionResponse -> {
              DispatchResult corrected =
                  QueryDispatcher.fromLlmResponse(
                      correctionResponse.structuredContent(), request.prompt(), request.catalog());
              return retryDispatchAsync(corrected, request, systemPrompt, attempt + 1);
            })
        .exceptionally(ex -> previous);
  }

  private ChartType resolveChartType(String type) {
    try {
      return ChartType.valueOf(type.toUpperCase());
    } catch (IllegalArgumentException e) {
      return ChartType.BAR;
    }
  }

  private DashboardLayout resolveLayout(String layout) {
    try {
      return DashboardLayout.valueOf(layout.toUpperCase());
    } catch (IllegalArgumentException e) {
      return DashboardLayout.GRID_2_COLS;
    }
  }

  // ── Deprecated SQL-first internals ──────────────────────────────────────────

  @Deprecated(since = "2.1.0")
  private AiRequest buildSqlRequest(QueryRequest queryRequest) {
    String content = QUERY_SQL_SYSTEM_PROMPT + queryRequest.schemaContext().toPromptText();
    return AiRequest.builder()
        .systemMessage(content)
        .userMessage(queryRequest.prompt())
        .temperature(queryRequest.temperature() != null ? queryRequest.temperature() : 0.0)
        .model(validModel(queryRequest.model()))
        .structuredOutput(true)
        .maxTokens(queryRequest.maxTokens())
        .jsonSchema(QUERY_SQL_RESPONSE_JSON_SCHEMA)
        .build();
  }

  @Deprecated(since = "2.1.0")
  private AiRequest buildSqlCorrectionRequest(
      QueryRequest queryRequest, String previousSql, List<String> issues) {
    String correctionMessage =
        queryRequest.prompt()
            + "\n\n---\nCorrection needed. Your previous SQL:\n"
            + previousSql
            + "\n\nIssues to fix:\n"
            + formatIssues(issues)
            + "\n\nReturn corrected SQL in the same JSON format.";
    return AiRequest.builder()
        .systemMessage(QUERY_SQL_SYSTEM_PROMPT + queryRequest.schemaContext().toPromptText())
        .userMessage(correctionMessage)
        .temperature(queryRequest.temperature() != null ? queryRequest.temperature() : 0.0)
        .model(validModel(queryRequest.model()))
        .structuredOutput(true)
        .maxTokens(queryRequest.maxTokens())
        .jsonSchema(QUERY_SQL_RESPONSE_JSON_SCHEMA)
        .build();
  }

  @Deprecated(since = "2.1.0")
  @SuppressWarnings("deprecation")
  private AiRequest buildDashboardSqlRequest(QueryRequest queryRequest) {
    String content = DASHBOARD_SQL_SYSTEM_PROMPT + queryRequest.schemaContext().toPromptText();
    return AiRequest.builder()
        .systemMessage(content)
        .userMessage(queryRequest.prompt())
        .temperature(queryRequest.temperature() != null ? queryRequest.temperature() : 0.0)
        .model(validModel(queryRequest.model()))
        .structuredOutput(true)
        .maxTokens(queryRequest.maxTokens())
        .jsonSchema(DASHBOARD_SQL_RESPONSE_JSON_SCHEMA)
        .build();
  }

  @Deprecated(since = "2.1.0")
  private AiRequest buildDashboardSqlCorrectionRequest(
      QueryRequest queryRequest, DashboardPlan previousPlan, List<String> issues) {
    String correctionMessage =
        queryRequest.prompt()
            + "\n\n---\nCorrection needed. Your previous dashboard plan:\n"
            + previousPlan.toPromptText()
            + "\n\nIssues to fix:\n"
            + formatIssues(issues)
            + "\n\nReturn corrected dashboard plan JSON in the same JSON format.";
    return AiRequest.builder()
        .systemMessage(DASHBOARD_SQL_SYSTEM_PROMPT + queryRequest.schemaContext().toPromptText())
        .userMessage(correctionMessage)
        .temperature(queryRequest.temperature() != null ? queryRequest.temperature() : 0.0)
        .model(validModel(queryRequest.model()))
        .structuredOutput(true)
        .maxTokens(queryRequest.maxTokens())
        .jsonSchema(DASHBOARD_SQL_RESPONSE_JSON_SCHEMA)
        .build();
  }

  /**
   * @deprecated since 2.1.0.
   */
  @Deprecated(since = "2.1.0")
  private AiSqlResponse parseSqlResponse(AiResponse response, QueryResult.Builder result) {
    String json = response.structuredContent();
    if (json == null || json.isBlank()) {
      result.validationIssue("AI response contained no structured content");
      return null;
    }
    try {
      JsonNode root = MAPPER.readTree(json);
      if (root.path("ambiguous").asBoolean(false)) {
        String note = root.path("ambiguityNote").asText("Request was ambiguous");
        result.interpretationNote(note);
        result.validationIssue("Request was ambiguous: " + note);
        return AiSqlResponse.ambiguous(note);
      }
      String sql = root.path("sql").asText(null);
      if (sql == null || sql.isBlank()) {
        result.validationIssue("AI response had no 'sql' field");
        return null;
      }
      return AiSqlResponse.ofSql(stripMarkdownCodeFences(sql));
    } catch (Exception e) {
      result.validationIssue("Failed to parse AI SQL response: " + e.getMessage());
      return null;
    }
  }

  /**
   * @deprecated since 2.1.0.
   */
  @Deprecated(since = "2.1.0")
  private DashboardPlan parseDashboardPlan(AiResponse response, DashboardResult.Builder result) {
    String json = response.structuredContent();
    if (json == null || json.isBlank()) {
      result.validationIssue("AI response contained no structured content");
      return null;
    }
    try {
      JsonNode root = MAPPER.readTree(json);
      DashboardPlan.Builder planBuilder =
          DashboardPlan.builder()
              .title(root.path("title").asText("Dashboard"))
              .layout(root.path("layout").asText("GRID_2_COLS"));

      for (JsonNode wNode : root.path("widgets")) {
        String widgetTitle = wNode.path("title").asText("Chart");
        WidgetPlan.Builder wpBuilder =
            WidgetPlan.builder()
                .title(widgetTitle)
                .chartType(wNode.path("chartType").asText("BAR"))
                .labelColumn(wNode.path("labelColumn").asText(""));

        JsonNode sqlNode = wNode.path("sql");
        if (!sqlNode.isMissingNode() && !sqlNode.isNull() && !sqlNode.asText("").isBlank()) {
          wpBuilder.rawSql(stripMarkdownCodeFences(sqlNode.asText("")));
        } else {
          result.validationIssue("Widget '" + widgetTitle + "' has no 'sql' field");
          return null;
        }

        for (JsonNode dsNode : wNode.path("datasets")) {
          wpBuilder.dataset(
              new WidgetPlan.DatasetSpec(
                  dsNode.path("column").asText(""), dsNode.path("label").asText("")));
        }
        planBuilder.widget(wpBuilder.build());
      }
      return planBuilder.build();
    } catch (Exception e) {
      result.validationIssue("Failed to parse AI dashboard plan response: " + e.getMessage());
      return null;
    }
  }

  // ── Shared utilities ────────────────────────────────────────────────────────

  private String validModel(String model) {
    return (model != null && !model.isBlank()) ? model : null;
  }

  private String stripMarkdownCodeFences(String sql) {
    String trimmed = sql.trim();
    if (trimmed.startsWith("```")) {
      int firstNewline = trimmed.indexOf('\n');
      if (firstNewline > 0) trimmed = trimmed.substring(firstNewline + 1);
      if (trimmed.endsWith("```"))
        trimmed = trimmed.substring(0, trimmed.lastIndexOf("```")).trim();
    }
    return trimmed;
  }

  private String formatIssues(List<String> issues) {
    StringBuilder sb = new StringBuilder();
    for (int i = 0; i < issues.size(); i++) {
      sb.append(i + 1).append(". ").append(issues.get(i)).append('\n');
    }
    return sb.toString();
  }

  // ── Builder ─────────────────────────────────────────────────────────────────

  /** Builder for {@link QuerierAi}. */
  public static final class Builder {

    private AiClient client;
    private RetryPolicy retryPolicy;

    private Builder() {}

    /**
     * Sets the {@link AiClient} used to communicate with the LLM endpoint.
     *
     * @param client the AI client
     * @return this builder
     */
    public Builder client(AiClient client) {
      this.client = client;
      return this;
    }

    /**
     * Sets the {@link RetryPolicy} for failed or invalid LLM responses.
     *
     * @param retryPolicy the retry policy
     * @return this builder
     */
    public Builder retryPolicy(RetryPolicy retryPolicy) {
      this.retryPolicy = retryPolicy;
      return this;
    }

    /**
     * Builds a new {@link QuerierAi} instance.
     *
     * @return a new instance
     */
    public QuerierAi build() {
      return new QuerierAi(this);
    }
  }
}
