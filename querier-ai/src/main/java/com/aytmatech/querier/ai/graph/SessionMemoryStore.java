package com.aytmatech.querier.ai.graph;

import java.util.Optional;

/**
 * Provides cross-session memory for a graph execution identified by a session ID.
 *
 * <p>Querier defines this interface only — no implementation is bundled. The developer supplies the
 * storage backend (Redis, JDBC, in-memory cache, etc.).
 *
 * <p>Lifecycle within a graph execution:
 *
 * <ol>
 *   <li>Before execution: {@link #load(String)} is called. When present, the summary is injected
 *       into the graph's execution context under the reserved key {@code "session_memory"}, making
 *       it visible to all nodes.
 *   <li>After execution: {@link #save(String, String)} is called with the session ID and the output
 *       of the configured {@link SessionMemorySummarizer}. Called even on partial failure.
 * </ol>
 *
 * <p><strong>Thread safety:</strong> Methods may be called from background threads when {@link
 * com.aytmatech.querier.ai.QuerierAi#runGraphAsync} is used. Implementations must be thread-safe.
 */
public interface SessionMemoryStore {

  /** Reserved context key under which the loaded session memory is injected. */
  String SESSION_MEMORY_KEY = "session_memory";

  /**
   * Loads the memory summary for the given session.
   *
   * @param sessionId the session identifier
   * @return the stored summary, or empty if no prior session exists or it has expired
   */
  Optional<String> load(String sessionId);

  /**
   * Persists the memory summary for the given session after execution completes. Called even when
   * the execution produced only a partial result.
   *
   * @param sessionId the session identifier
   * @param summary the summary produced by the configured {@link SessionMemorySummarizer}
   */
  void save(String sessionId, String summary);
}
