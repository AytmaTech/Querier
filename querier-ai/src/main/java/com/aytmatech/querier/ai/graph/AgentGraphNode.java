package com.aytmatech.querier.ai.graph;

/**
 * A vertex in an {@link AgentGraph}. The sealed hierarchy has exactly two implementations:
 *
 * <ul>
 *   <li>{@link LeafAgentNode} — runs a single {@link com.aytmatech.querier.ai.agent.AgentLoop} with
 *       a {@link com.aytmatech.querier.ai.catalog.QueryCatalog}. Leaf of the execution tree.
 *   <li>{@link OrchestratorGraphNode} — runs a coordinator LLM that dynamically routes among
 *       sub-agents declared in an {@link com.aytmatech.querier.ai.orchestration.AgentRegistry}.
 * </ul>
 *
 * <p>Both types are first-class graph citizens — they may appear anywhere in the topology, run in
 * parallel with each other, or be sequenced in any order.
 *
 * <p>Instances are created exclusively via their respective builders or factory methods.
 */
public sealed interface AgentGraphNode permits LeafAgentNode, OrchestratorGraphNode {

  /**
   * Unique node identifier within the graph. Becomes the key under which this node's answer is
   * stored in the execution context after the node completes. Recommended format: {@code
   * [a-zA-Z0-9_-]+}.
   *
   * @return the node's unique identifier
   */
  String id();

  /**
   * Human-readable description of this node's responsibility. Used for logging, graph
   * visualisation, and — for {@link OrchestratorGraphNode} — to inform the orchestrator LLM.
   *
   * @return the node description
   */
  String description();
}
