package com.aytmatech.querier.ai.graph;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.QueryRunner;
import com.aytmatech.querier.Select;
import com.aytmatech.querier.ai.catalog.QuerierTool;
import com.aytmatech.querier.ai.catalog.QueryCatalog;
import com.aytmatech.querier.annotation.Table;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class AgentGraphBuilderTest {

  @Table("customers")
  static class Customer {
    public String getName() {
      return null;
    }

    public int getId() {
      return 0;
    }
  }

  static class MinCatalog {
    @QuerierTool(description = "t")
    public Select tool() {
      return Select.builder().select(Customer::getName).from(Customer.class).build();
    }
  }

  private static final QueryCatalog C = QueryCatalog.builder().tools(new MinCatalog()).build();
  private static final QueryRunner R = s -> List.of();

  private LeafAgentNode leaf(String id) {
    return LeafAgentNode.of(id, id + " desc", C, R);
  }

  @Test
  void singleNodeGraphAutoDetectsEndNode() {
    AgentGraph g = AgentGraph.builder().node(leaf("a")).build();
    assertEquals("a", g.endNodeId());
  }

  @Test
  void linearGraphTopologicalOrder() {
    AgentGraph g = AgentGraph.linear(leaf("a"), leaf("b"), leaf("c"));
    assertEquals(List.of("a", "b", "c"), g.topologicalOrder());
    assertEquals("c", g.endNodeId());
  }

  @Test
  void forkAndFanIn() {
    AgentGraph g = AgentGraph.fanOut(leaf("start"), List.of(leaf("b1"), leaf("b2")), leaf("sink"));

    assertTrue(g.successors("start").contains("b1"));
    assertTrue(g.successors("start").contains("b2"));
    assertTrue(g.predecessors("sink").contains("b1"));
    assertTrue(g.predecessors("sink").contains("b2"));
    assertEquals("sink", g.endNodeId());
    assertEquals(Set.of("start"), g.startNodeIds());
  }

  @Test
  void multipleSinksRequireExplicitEndNode() {
    assertThrows(
        IllegalStateException.class,
        () ->
            AgentGraph.builder()
                .node(leaf("a"))
                .node(leaf("b"))
                .node(leaf("c"))
                .edge("a", "b")
                .edge("a", "c")
                .build());
  }

  @Test
  void multipleSinksWithExplicitEndNodeSucceeds() {
    AgentGraph g =
        AgentGraph.builder()
            .node(leaf("a"))
            .node(leaf("b"))
            .node(leaf("c"))
            .edge("a", "b")
            .edge("a", "c")
            .endNode("b")
            .build();
    assertEquals("b", g.endNodeId());
  }

  @Test
  void invalidGraph() {
    IllegalStateException ex =
        assertThrows(
            IllegalStateException.class,
            () ->
                AgentGraph.builder()
                    .node(leaf("a"))
                    .node(leaf("b"))
                    .node(leaf("c"))
                    .edge("a", "b")
                    .edge("b", "c")
                    .edge("c", "a")
                    .build());
    assertTrue(ex.getMessage().contains("Unreachable nodes detected"));
  }

  @Test
  void unreachableNodeDetected() {
    assertThrows(
        IllegalStateException.class,
        () ->
            AgentGraph.builder()
                .node(leaf("a"))
                .node(leaf("b"))
                .node(leaf("orphan"))
                .edge("a", "b")
                .build());
  }

  @Test
  void edgeToUndeclaredNodeThrows() {
    assertThrows(
        IllegalArgumentException.class,
        () -> AgentGraph.builder().node(leaf("a")).edge("a", "ghost").build());
  }

  @Test
  void duplicateEdgeThrows() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            AgentGraph.builder()
                .node(leaf("a"))
                .node(leaf("b"))
                .edge("a", "b")
                .edge("a", "b")
                .build());
  }

  @Test
  void endNodeWithOutgoingEdgesThrows() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            AgentGraph.builder()
                .node(leaf("a"))
                .node(leaf("b"))
                .node(leaf("c"))
                .edge("a", "b")
                .edge("b", "c")
                .endNode("b")
                .build());
  }

  @Test
  void emptyGraphThrows() {
    assertThrows(IllegalStateException.class, () -> AgentGraph.builder().build());
  }

  @Test
  void conditionalEdgeStoredCorrectly() {
    EdgeCondition cond = ctx -> true;
    AgentGraph g =
        AgentGraph.builder()
            .node(leaf("a"))
            .node(leaf("b"))
            .node(leaf("c"))
            .edge("a", "b")
            .conditionalEdge("b", "c", cond)
            .build();

    assertTrue(g.edgeCondition("a", "b").isEmpty()); // unconditional
    assertTrue(g.edgeCondition("b", "c").isPresent()); // conditional
    assertSame(cond, g.edgeCondition("b", "c").get());
  }

  @Test
  void startNodesAreNodesWithNoPredecessors() {
    AgentGraph g =
        AgentGraph.builder()
            .node(leaf("a"))
            .node(leaf("b"))
            .node(leaf("c"))
            .edge("a", "c")
            .edge("b", "c")
            .endNode("c")
            .build();

    assertEquals(Set.of("a", "b"), g.startNodeIds());
  }

  @Test
  void warningForNodeWithOnlyConditionalIncomingEdges() {
    AgentGraph g =
        AgentGraph.builder()
            .node(leaf("src"))
            .node(leaf("cond_target"))
            .node(leaf("sink"))
            .conditionalEdge("src", "cond_target", ctx -> true)
            .edge("cond_target", "sink")
            .build();

    assertFalse(g.buildWarnings().isEmpty());
    assertTrue(g.buildWarnings().get(0).contains("cond_target"));
  }
}
