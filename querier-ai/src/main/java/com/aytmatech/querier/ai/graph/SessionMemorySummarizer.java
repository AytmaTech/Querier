package com.aytmatech.querier.ai.graph;

/**
 * Produces the string to be persisted to {@link SessionMemoryStore} after a graph execution.
 *
 * <p>Default behaviour when not configured on {@link AgentGraphRequest}: saves {@code
 * result.answer().orElse("")}.
 *
 * <p>Override to store richer context — key metrics, extracted entities, or domain-specific
 * summaries that are more useful for the next session than the raw final answer.
 *
 * <pre>{@code
 * SessionMemorySummarizer summarizer = result ->
 *     result.traceFor("final_report")
 *         .flatMap(AgentNodeTrace::answer)
 *         .map(a -> "Previous analysis: " + a.substring(0, Math.min(a.length(), 500)))
 *         .orElse("");
 * }</pre>
 */
@FunctionalInterface
public interface SessionMemorySummarizer {

  /**
   * Produces a summary string from the graph result to be stored for the next session.
   *
   * @param result the completed graph result
   * @return the summary string to persist; must not be null
   */
  String summarize(AgentGraphResult result);
}
