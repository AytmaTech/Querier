package com.aytmatech.querier.ai.graph;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;

/** Performs all build-time structural validation of an {@link AgentGraph}. */
final class GraphValidator {

  private GraphValidator() {}

  static void validate(
      Map<String, AgentGraphNode> nodes,
      Map<String, Map<String, EdgeCondition>> edgeConditions,
      String declaredEndNode) {

    if (nodes.isEmpty()) {
      throw new IllegalStateException("AgentGraph must contain at least one node");
    }

    if (declaredEndNode != null && !nodes.containsKey(declaredEndNode)) {
      throw new IllegalArgumentException(
          "Declared endNode '" + declaredEndNode + "' is not a declared node");
    }

    if (declaredEndNode != null) {
      Map<String, EdgeCondition> outgoing = edgeConditions.get(declaredEndNode);
      if (outgoing != null && !outgoing.isEmpty()) {
        throw new IllegalArgumentException(
            "Declared endNode '"
                + declaredEndNode
                + "' must have no outgoing edges, but has: "
                + outgoing.keySet());
      }
    }

    Map<String, Set<String>> succ = new java.util.LinkedHashMap<>();
    Map<String, Set<String>> pred = new java.util.LinkedHashMap<>();
    nodes
        .keySet()
        .forEach(
            n -> {
              succ.put(n, new HashSet<>());
              pred.put(n, new HashSet<>());
            });
    edgeConditions.forEach(
        (from, targets) ->
            targets
                .keySet()
                .forEach(
                    to -> {
                      succ.get(from).add(to);
                      pred.get(to).add(from);
                    }));

    // Check all nodes reachable from start nodes (BFS forward)
    Set<String> startNodes = new HashSet<>();
    nodes
        .keySet()
        .forEach(
            n -> {
              if (pred.get(n).isEmpty()) startNodes.add(n);
            });

    Set<String> reachable = new HashSet<>();
    Queue<String> bfsQueue = new LinkedList<>(startNodes);
    while (!bfsQueue.isEmpty()) {
      String n = bfsQueue.poll();
      if (reachable.add(n)) {
        succ.getOrDefault(n, Set.of()).forEach(bfsQueue::offer);
      }
    }

    Set<String> unreachable = new HashSet<>(nodes.keySet());
    unreachable.removeAll(reachable);
    if (!unreachable.isEmpty()) {
      throw new IllegalStateException("Unreachable nodes detected: " + unreachable);
    }
  }

  static List<String> buildWarnings(
      Map<String, AgentGraphNode> nodes,
      Map<String, Map<String, EdgeCondition>> edgeConditions,
      Map<String, Set<String>> predecessorIds,
      String endNodeId) {

    List<String> warnings = new ArrayList<>();

    for (String nodeId : nodes.keySet()) {
      Set<String> preds = predecessorIds.getOrDefault(nodeId, Set.of());
      if (preds.isEmpty()) continue;

      boolean allConditional =
          preds.stream()
              .allMatch(
                  predId -> {
                    Map<String, EdgeCondition> outgoing = edgeConditions.get(predId);
                    if (outgoing == null) return false;
                    EdgeCondition cond = outgoing.get(nodeId);
                    return cond != null;
                  });

      if (allConditional) {
        String msg =
            "Node '"
                + nodeId
                + "' has only conditional incoming edges and may never execute at runtime";
        if (nodeId.equals(endNodeId)) {
          msg =
              "End node '"
                  + nodeId
                  + "' has only conditional incoming edges; "
                  + "the graph may produce no answer at runtime";
        }
        warnings.add(msg);
      }
    }

    return warnings;
  }
}
