package com.aytmatech.querier.ai.graph;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;

/**
 * An immutable directed acyclic graph (DAG) of {@link AgentGraphNode}s defining a multi-agent
 * execution topology.
 *
 * <p>The execution engine derives parallelism and sequencing automatically from the graph structure
 * — no explicit parallel/sequential declaration is needed. Nodes whose predecessors have all
 * completed run concurrently via {@link java.util.concurrent.CompletableFuture}.
 *
 * <p>All structural problems (cycles, unreachable nodes, etc.) are caught at {@link
 * Builder#build()} time, never at request execution time.
 *
 * <p>An {@code AgentGraph} is immutable and reusable — build once at application startup and submit
 * it on every {@link AgentGraphRequest}.
 *
 * <p>Example:
 *
 * <pre>{@code
 * static final AgentGraph GRAPH = AgentGraph.builder()
 *     .node(LeafAgentNode.of("data_prep", ..., catalog, runner))
 *     .node(LeafAgentNode.of("analysis",  ..., catalog, runner))
 *     .node(LeafAgentNode.of("report",    ..., catalog, runner))
 *     .edge("data_prep", "analysis")
 *     .edge("analysis",  "report")
 *     .build();   // "report" auto-detected as end node
 * }</pre>
 */
public final class AgentGraph {

  private final Map<String, AgentGraphNode> nodes;
  private final Map<String, Set<String>> successorIds;
  private final Map<String, Set<String>> predecessorIds;
  private final Map<String, Map<String, EdgeCondition>> edgeConditions;
  private final String endNodeId;
  private final List<String> topologicalOrderCache;
  private final List<String> buildWarnings;

  private AgentGraph(
      Map<String, AgentGraphNode> nodes,
      Map<String, Set<String>> successorIds,
      Map<String, Set<String>> predecessorIds,
      Map<String, Map<String, EdgeCondition>> edgeConditions,
      String endNodeId,
      List<String> topologicalOrder,
      List<String> buildWarnings) {
    this.nodes = Collections.unmodifiableMap(new LinkedHashMap<>(nodes));
    this.successorIds = copySetMap(successorIds);
    this.predecessorIds = copySetMap(predecessorIds);
    this.edgeConditions = copyEdgeConditions(edgeConditions);
    this.endNodeId = endNodeId;
    this.topologicalOrderCache = List.copyOf(topologicalOrder);
    this.buildWarnings = List.copyOf(buildWarnings);
  }

  /**
   * Looks up a node by its ID.
   *
   * @param nodeId the node identifier
   * @return the node
   * @throws IllegalArgumentException if no node with that ID exists
   */
  public AgentGraphNode node(String nodeId) {
    AgentGraphNode n = nodes.get(nodeId);
    if (n == null) throw new IllegalArgumentException("No node '" + nodeId + "' in graph");
    return n;
  }

  /**
   * Returns all declared nodes in registration order.
   *
   * @return unmodifiable collection of nodes
   */
  public Collection<AgentGraphNode> nodes() {
    return nodes.values();
  }

  /**
   * Returns the IDs of direct successors of the given node.
   *
   * @param nodeId the source node ID
   * @return unmodifiable set of successor IDs; empty if none
   */
  public Set<String> successors(String nodeId) {
    return successorIds.getOrDefault(nodeId, Set.of());
  }

  /**
   * Returns the IDs of direct predecessors of the given node.
   *
   * @param nodeId the target node ID
   * @return unmodifiable set of predecessor IDs; empty if none
   */
  public Set<String> predecessors(String nodeId) {
    return predecessorIds.getOrDefault(nodeId, Set.of());
  }

  /**
   * Returns the IDs of all start nodes — nodes with no predecessors. All start nodes are submitted
   * for execution simultaneously when the graph starts.
   *
   * @return unmodifiable set of start node IDs; always non-empty
   */
  public Set<String> startNodeIds() {
    Set<String> starts = new LinkedHashSet<>();
    for (String id : nodes.keySet()) {
      if (predecessors(id).isEmpty()) starts.add(id);
    }
    return Collections.unmodifiableSet(starts);
  }

  /**
   * Returns the terminal node's ID. The terminal node's answer becomes {@link
   * AgentGraphResult#answer()}.
   *
   * @return the end node ID
   */
  public String endNodeId() {
    return endNodeId;
  }

  /**
   * Returns the nodes in topological execution order, computed at build time. Independent branches
   * at the same level appear in registration order.
   *
   * @return unmodifiable topological ordering of node IDs
   */
  public List<String> topologicalOrder() {
    return topologicalOrderCache;
  }

  /**
   * Returns the condition on the directed edge from {@code from} to {@code to}, or empty if the
   * edge is unconditional.
   *
   * @param from source node ID
   * @param to target node ID
   * @return the condition, or empty if unconditional
   * @throws IllegalArgumentException if no edge exists between these nodes
   */
  public Optional<EdgeCondition> edgeCondition(String from, String to) {
    Map<String, EdgeCondition> outgoing = edgeConditions.get(from);
    if (outgoing == null || !outgoing.containsKey(to)) {
      throw new IllegalArgumentException("No edge from '" + from + "' to '" + to + "'");
    }
    return Optional.ofNullable(outgoing.get(to));
  }

  /**
   * Returns warnings produced during graph construction. Warnings indicate potentially problematic
   * but structurally valid configurations, such as nodes that may never execute due to having only
   * conditional incoming edges.
   *
   * @return unmodifiable list of warning messages; empty if none
   */
  public List<String> buildWarnings() {
    return buildWarnings;
  }

  /**
   * Returns a serialisable topology snapshot of this graph's structure. No runtime objects ({@link
   * com.aytmatech.querier.ai.catalog.QueryCatalog}, {@link com.aytmatech.querier.QueryRunner},
   * etc.) are included.
   *
   * @return a topology snapshot
   */
  public AgentGraphTopology toTopology() {
    return AgentGraphTopology.from(this);
  }

  /**
   * Creates a linear sequential chain: {@code nodes[0] → nodes[1] → ... → nodes[n]}. The last node
   * is auto-detected as the end node.
   *
   * @param nodes the chain nodes in execution order; at least one required
   * @return a fully validated sequential graph
   * @throws IllegalArgumentException if no nodes are provided
   */
  public static AgentGraph linear(AgentGraphNode... nodes) {
    if (nodes == null || nodes.length == 0) {
      throw new IllegalArgumentException("linear() requires at least one node");
    }
    Builder b = builder();
    for (AgentGraphNode n : nodes) b.node(n);
    for (int i = 0; i < nodes.length - 1; i++) {
      b.edge(nodes[i].id(), nodes[i + 1].id());
    }
    return b.build();
  }

  /**
   * Creates a fan-out / fan-in graph: {@code source → {branches[0], ..., branches[n]} → sink}. All
   * branches run in parallel. {@code sink} is the end node and waits for all branches.
   *
   * @param source the initial node
   * @param branches the parallel branches (at least one required)
   * @param sink the terminal fan-in node
   * @return a fully validated fan-out graph
   * @throws IllegalArgumentException if branches is empty
   */
  public static AgentGraph fanOut(
      AgentGraphNode source, List<AgentGraphNode> branches, AgentGraphNode sink) {
    if (branches == null || branches.isEmpty()) {
      throw new IllegalArgumentException("fanOut() requires at least one branch");
    }
    Builder b = builder().node(source);
    for (AgentGraphNode branch : branches) {
      b.node(branch).edge(source.id(), branch.id());
    }
    b.node(sink);
    for (AgentGraphNode branch : branches) {
      b.edge(branch.id(), sink.id());
    }
    return b.build();
  }

  /**
   * Creates a new {@link Builder}.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  private static Map<String, Set<String>> copySetMap(Map<String, Set<String>> src) {
    Map<String, Set<String>> copy = new LinkedHashMap<>();
    src.forEach((k, v) -> copy.put(k, Collections.unmodifiableSet(new LinkedHashSet<>(v))));
    return Collections.unmodifiableMap(copy);
  }

  private static Map<String, Map<String, EdgeCondition>> copyEdgeConditions(
      Map<String, Map<String, EdgeCondition>> src) {
    Map<String, Map<String, EdgeCondition>> copy = new LinkedHashMap<>();
    src.forEach((k, v) -> copy.put(k, Collections.unmodifiableMap(new LinkedHashMap<>(v))));
    return Collections.unmodifiableMap(copy);
  }

  Map<String, Map<String, EdgeCondition>> edgeConditionsMap() {
    return edgeConditions;
  }

  /** Builder for {@link AgentGraph}. */
  public static final class Builder {

    private final Map<String, AgentGraphNode> nodes = new LinkedHashMap<>();
    private final Map<String, Map<String, EdgeCondition>> edgeConditions = new LinkedHashMap<>();
    private String declaredEndNodeId = null;

    private Builder() {}

    /**
     * Declares a graph node. Duplicate ID replaces the previous registration. Must be called before
     * any edge referencing this node.
     *
     * @param node the node to register
     * @return this builder
     */
    public Builder node(AgentGraphNode node) {
      Objects.requireNonNull(node, "node must not be null");
      nodes.put(node.id(), node);
      return this;
    }

    /**
     * Declares an unconditional directed edge. The target node waits for all its predecessors
     * before starting.
     *
     * @param from source node ID; must be a declared node
     * @param to target node ID; must be a declared node
     * @return this builder
     * @throws IllegalArgumentException if source or target has not been declared, or if the edge
     *     already exists
     */
    public Builder edge(String from, String to) {
      return addEdge(from, to, null);
    }

    /**
     * Declares a conditional directed edge. The target starts only when this condition evaluates to
     * {@code true} after the source completes.
     *
     * @param from source node ID; must be a declared node
     * @param to target node ID; must be a declared node
     * @param condition the edge condition; must not be null
     * @return this builder
     * @throws IllegalArgumentException if source or target has not been declared, or if the edge
     *     already exists
     */
    public Builder conditionalEdge(String from, String to, EdgeCondition condition) {
      Objects.requireNonNull(condition, "condition must not be null");
      return addEdge(from, to, condition);
    }

    /**
     * Declares the terminal node whose answer becomes {@link AgentGraphResult#answer()}. Optional
     * when the graph has exactly one sink — that sink is auto-detected. Required when multiple
     * sinks exist.
     *
     * @param nodeId the end node ID; must be a declared node with no outgoing edges
     * @return this builder
     */
    public Builder endNode(String nodeId) {
      Objects.requireNonNull(nodeId, "endNode nodeId must not be null");
      this.declaredEndNodeId = nodeId;
      return this;
    }

    /**
     * Builds and validates the graph. All structural problems are detected here.
     *
     * @return a fully validated {@link AgentGraph}
     * @throws IllegalStateException if the graph has cycles, unreachable nodes, or multiple sinks
     *     without an explicit end node
     * @throws IllegalArgumentException if any edge references an undeclared node, or the declared
     *     end node has outgoing edges
     */
    public AgentGraph build() {
      GraphValidator.validate(nodes, edgeConditions, declaredEndNodeId);

      Map<String, Set<String>> succ = new LinkedHashMap<>();
      Map<String, Set<String>> pred = new LinkedHashMap<>();
      for (String nodeId : nodes.keySet()) {
        succ.put(nodeId, new LinkedHashSet<>());
        pred.put(nodeId, new LinkedHashSet<>());
      }
      edgeConditions.forEach(
          (from, targets) ->
              targets
                  .keySet()
                  .forEach(
                      to -> {
                        succ.get(from).add(to);
                        pred.get(to).add(from);
                      }));

      // Topological sort (Kahn's algorithm)
      List<String> topoOrder = topologicalSort(nodes.keySet(), succ, pred);

      String endNodeId = resolveEndNode(nodes.keySet(), succ, declaredEndNodeId);

      List<String> warnings = GraphValidator.buildWarnings(nodes, edgeConditions, pred, endNodeId);

      return new AgentGraph(nodes, succ, pred, edgeConditions, endNodeId, topoOrder, warnings);
    }

    private Builder addEdge(String from, String to, EdgeCondition condition) {
      if (!nodes.containsKey(from)) {
        throw new IllegalArgumentException(
            "Edge source '" + from + "' is not a declared node. Declare it with .node() first.");
      }
      if (!nodes.containsKey(to)) {
        throw new IllegalArgumentException(
            "Edge target '" + to + "' is not a declared node. Declare it with .node() first.");
      }
      Map<String, EdgeCondition> outgoing =
          edgeConditions.computeIfAbsent(from, k -> new LinkedHashMap<>());
      if (outgoing.containsKey(to)) {
        throw new IllegalArgumentException("Duplicate edge from '" + from + "' to '" + to + "'");
      }
      outgoing.put(to, condition);
      return this;
    }

    private static List<String> topologicalSort(
        Set<String> allNodes, Map<String, Set<String>> succ, Map<String, Set<String>> pred) {
      Map<String, Integer> inDegree = new LinkedHashMap<>();
      allNodes.forEach(n -> inDegree.put(n, pred.getOrDefault(n, Set.of()).size()));

      Queue<String> queue = new LinkedList<>();
      for (String n : allNodes) {
        if (inDegree.get(n) == 0) queue.offer(n);
      }

      List<String> result = new ArrayList<>();
      while (!queue.isEmpty()) {
        String n = queue.poll();
        result.add(n);
        for (String s : succ.getOrDefault(n, Set.of())) {
          int deg = inDegree.get(s) - 1;
          inDegree.put(s, deg);
          if (deg == 0) queue.offer(s);
        }
      }

      if (result.size() != allNodes.size()) {
        Set<String> cycleNodes = new LinkedHashSet<>(allNodes);
        cycleNodes.removeAll(new HashSet<>(result));
        throw new IllegalStateException("Cycle detected involving nodes: " + cycleNodes);
      }
      return result;
    }

    private static String resolveEndNode(
        Set<String> allNodes, Map<String, Set<String>> succ, String declared) {
      if (declared != null) return declared;

      List<String> sinks = new ArrayList<>();
      for (String n : allNodes) {
        if (succ.getOrDefault(n, Set.of()).isEmpty()) sinks.add(n);
      }
      if (sinks.size() == 1) return sinks.get(0);
      throw new IllegalStateException(
          "Graph has multiple sink nodes "
              + sinks
              + " — declare the terminal node explicitly with .endNode(\"nodeId\")");
    }
  }
}
