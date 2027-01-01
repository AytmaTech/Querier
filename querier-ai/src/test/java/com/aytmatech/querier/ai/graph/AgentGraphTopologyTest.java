package com.aytmatech.querier.ai.graph;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.Select;
import com.aytmatech.querier.ai.catalog.QuerierTool;
import com.aytmatech.querier.ai.catalog.QueryCatalog;
import com.aytmatech.querier.annotation.Table;
import java.util.List;
import org.junit.jupiter.api.Test;

class AgentGraphTopologyTest {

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
  private static final com.aytmatech.querier.QueryRunner R = s -> List.of();

  private AgentGraph buildLinearGraph() {
    return AgentGraph.linear(
        LeafAgentNode.of("step1", "Step one", C, R),
        LeafAgentNode.of("step2", "Step two", C, R),
        LeafAgentNode.of("step3", "Step three", C, R));
  }

  @Test
  void roundTripJson() {
    AgentGraph original = buildLinearGraph();
    String json = original.toTopology().toJson();
    assertNotNull(json);
    assertTrue(json.contains("step1"));
    assertTrue(json.contains("step2"));
    assertTrue(json.contains("step3"));
  }

  @Test
  void fromJsonAndWire() {
    AgentGraph original = buildLinearGraph();
    String json = original.toTopology().toJson();

    AgentGraphTopology topology = AgentGraphTopology.fromJson(json);
    AgentGraph rewired =
        topology
            .wire()
            .leafNode("step1", C, R)
            .leafNode("step2", C, R)
            .leafNode("step3", C, R)
            .build();

    assertEquals(original.topologicalOrder(), rewired.topologicalOrder());
    assertEquals(original.endNodeId(), rewired.endNodeId());
    assertEquals(original.startNodeIds(), rewired.startNodeIds());
    assertEquals(original.successors("step1"), rewired.successors("step1"));
    assertEquals(original.successors("step2"), rewired.successors("step2"));
    assertEquals(original.predecessors("step2"), rewired.predecessors("step2"));
    assertEquals(original.predecessors("step3"), rewired.predecessors("step3"));
  }

  @Test
  void fromYamlAndWire() {
    AgentGraph original = buildLinearGraph();
    String yaml = original.toTopology().toYaml();

    AgentGraphTopology topology = AgentGraphTopology.fromYaml(yaml);
    AgentGraph rewired =
        topology
            .wire()
            .leafNode("step1", C, R)
            .leafNode("step2", C, R)
            .leafNode("step3", C, R)
            .build();

    assertEquals(original.topologicalOrder(), rewired.topologicalOrder());
    assertEquals(original.endNodeId(), rewired.endNodeId());
    assertEquals(original.startNodeIds(), rewired.startNodeIds());
    assertEquals(original.successors("step1"), rewired.successors("step1"));
    assertEquals(original.successors("step2"), rewired.successors("step2"));
    assertEquals(original.predecessors("step2"), rewired.predecessors("step2"));
    assertEquals(original.predecessors("step3"), rewired.predecessors("step3"));
  }

  @Test
  void wiredGraphFailsWhenNodeNotWired() {
    AgentGraph original = buildLinearGraph();
    String json = original.toTopology().toJson();
    AgentGraphTopology topology = AgentGraphTopology.fromJson(json);

    assertThrows(
        IllegalStateException.class,
        () ->
            topology
                .wire()
                .leafNode("step1", C, R)
                .leafNode("step2", C, R)
                // step3 not wired
                .build());
  }

  @Test
  void dotOutputContainsNodeIds() {
    String dot = buildLinearGraph().toTopology().toDot();
    assertTrue(dot.contains("step1"));
    assertTrue(dot.contains("step2"));
    assertTrue(dot.contains("step3"));
    assertTrue(dot.contains("digraph AgentGraph"));
  }

  @Test
  void invalidJsonThrows() {
    assertThrows(RuntimeException.class, () -> AgentGraphTopology.fromJson("not json"));
  }

  @Test
  void conditionalEdgeRecordedInTopology() {
    AgentGraph g =
        AgentGraph.builder()
            .node(LeafAgentNode.of("a", "a", C, R))
            .node(LeafAgentNode.of("b", "b", C, R))
            .node(LeafAgentNode.of("c", "c", C, R))
            .edge("a", "b")
            .conditionalEdge("a", "c", ctx -> true)
            .endNode("b")
            .build();

    String dot = g.toTopology().toDot();
    // Conditional edge should appear as dashed
    assertTrue(dot.contains("dashed"));
  }
}
