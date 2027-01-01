package com.aytmatech.querier.ai.graph;

import com.aytmatech.querier.QueryRunner;
import com.aytmatech.querier.ai.catalog.QueryCatalog;
import com.aytmatech.querier.ai.orchestration.AgentRegistry;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * A serialisable snapshot of an {@link AgentGraph}'s structural topology.
 *
 * <p>Contains node descriptors and edges — no runtime objects ({@link
 * com.aytmatech.querier.ai.catalog.QueryCatalog}, {@link com.aytmatech.querier.QueryRunner}, {@link
 * com.aytmatech.querier.ai.orchestration.AgentRegistry}, or {@link EdgeCondition} implementations).
 * Those are wired in code during the {@link WireBuilder} phase.
 *
 * <p>Typical config-driven workflow:
 *
 * <pre>{@code
 * AgentGraphTopology topology = AgentGraphTopology.fromJson(Files.readString(configPath));
 *
 * AgentGraph graph = topology.wire()
 *     .leafNode("data_prep", catalog, runner)
 *     .orchestratorNode("regional", registry)
 *     .condition("high_risk", ctx -> ctx.sourceAnswer().orElse("").contains("RISK"))
 *     .build();
 * }</pre>
 */
public final class AgentGraphTopology {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private final List<NodeDescriptor> nodeDescriptors;
  private final List<EdgeDescriptor> edgeDescriptors;
  private final String endNode;
  private final String version;

  private AgentGraphTopology(
      List<NodeDescriptor> nodes, List<EdgeDescriptor> edges, String endNode) {
    this.nodeDescriptors = List.copyOf(nodes);
    this.edgeDescriptors = List.copyOf(edges);
    this.endNode = endNode;
    this.version = "1.0";
  }

  /**
   * Serialises this topology to JSON.
   *
   * @return JSON string; never null
   * @throws RuntimeException if serialisation fails
   */
  public String toJson() {
    try {
      return MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(toJsonModel());
    } catch (Exception e) {
      throw new RuntimeException("Failed to serialise AgentGraphTopology to JSON", e);
    }
  }

  /**
   * Serialises this topology to YAML. Requires {@code jackson-dataformat-yaml} on the classpath.
   *
   * @return YAML string; never null
   * @throws UnsupportedOperationException if the YAML module is not on the classpath
   */
  public String toYaml() {
    try {
      Class<?> yamlMapperClass = Class.forName("com.fasterxml.jackson.dataformat.yaml.YAMLMapper");
      ObjectMapper yamlMapper =
          (ObjectMapper) yamlMapperClass.getDeclaredConstructor().newInstance();
      return yamlMapper.writerWithDefaultPrettyPrinter().writeValueAsString(toJsonModel());
    } catch (ClassNotFoundException e) {
      throw new UnsupportedOperationException(
          "YAML serialisation requires 'jackson-dataformat-yaml' on the classpath", e);
    } catch (Exception e) {
      throw new RuntimeException("Failed to serialise AgentGraphTopology to YAML", e);
    }
  }

  /**
   * Generates a Graphviz DOT representation of this topology for visualisation.
   *
   * @return DOT format string
   */
  public String toDot() {
    StringBuilder sb = new StringBuilder();
    sb.append("digraph AgentGraph {\n");
    sb.append("  rankdir=LR\n");
    sb.append("  graph [label=\"Agent Graph\", fontsize=14]\n\n");

    for (NodeDescriptor n : nodeDescriptors) {
      boolean isEnd = n.id.equals(endNode);
      String shape = "orchestrator".equals(n.type) ? "diamond" : (isEnd ? "doublebox" : "box");
      String color =
          "orchestrator".equals(n.type) ? "lightyellow" : (isEnd ? "lightgreen" : "lightblue");
      sb.append(
          String.format(
              "  %s [label=\"%s\\n[%s]\", shape=%s, style=filled, fillcolor=%s]%n",
              n.id, n.id, n.type, shape, color));
    }
    sb.append('\n');

    for (EdgeDescriptor e : edgeDescriptors) {
      if (e.condition != null) {
        sb.append(
            String.format("  %s -> %s [label=\"%s\", style=dashed]%n", e.from, e.to, e.condition));
      } else {
        sb.append(String.format("  %s -> %s%n", e.from, e.to));
      }
    }
    sb.append("}\n");
    return sb.toString();
  }

  /**
   * Deserialises a topology from JSON.
   *
   * @param json the JSON string
   * @return the topology
   * @throws RuntimeException if deserialisation fails
   */
  public static AgentGraphTopology fromJson(String json) {
    Objects.requireNonNull(json, "json must not be null");
    try {
      TopologyJson model = MAPPER.readValue(json, TopologyJson.class);
      return fromModel(model);
    } catch (Exception e) {
      throw new RuntimeException(
          "Failed to deserialise AgentGraphTopology from JSON: " + e.getMessage(), e);
    }
  }

  /**
   * Deserialises a topology from YAML. Requires {@code jackson-dataformat-yaml}.
   *
   * @param yaml the YAML string
   * @return the topology
   */
  public static AgentGraphTopology fromYaml(String yaml) {
    Objects.requireNonNull(yaml, "yaml must not be null");
    try {
      Class<?> yamlMapperClass = Class.forName("com.fasterxml.jackson.dataformat.yaml.YAMLMapper");
      ObjectMapper yamlMapper =
          (ObjectMapper) yamlMapperClass.getDeclaredConstructor().newInstance();
      TopologyJson model = yamlMapper.readValue(yaml, TopologyJson.class);
      return fromModel(model);
    } catch (ClassNotFoundException e) {
      throw new UnsupportedOperationException(
          "YAML deserialisation requires 'jackson-dataformat-yaml' on the classpath", e);
    } catch (Exception e) {
      throw new RuntimeException("Failed to deserialise AgentGraphTopology from YAML", e);
    }
  }

  /**
   * Returns a {@link WireBuilder} to connect this topology's structure with runtime implementations
   * ({@link QueryCatalog}, {@link QueryRunner}, {@link AgentRegistry}).
   *
   * @return a new wire builder
   */
  public WireBuilder wire() {
    return new WireBuilder(this);
  }

  static AgentGraphTopology from(AgentGraph graph) {
    List<NodeDescriptor> nodes = new ArrayList<>();
    for (AgentGraphNode node : graph.nodes()) {
      NodeDescriptor d = new NodeDescriptor();
      d.id = node.id();
      d.description = node.description();
      if (node instanceof LeafAgentNode leaf) {
        d.type = "leaf";
        d.maxTurns = leaf.maxTurns();
        d.model = leaf.model();
        d.temperature = leaf.temperature();
        d.maxTokens = leaf.maxTokens();
        d.prompt = leaf.prompt().orElse(null);
      } else if (node instanceof OrchestratorGraphNode orch) {
        d.type = "orchestrator";
        d.maxOrchestratorTurns = orch.maxOrchestratorTurns();
        d.maxAgentCalls = orch.maxAgentCalls();
        d.allowParallel = orch.allowParallel();
        d.model = orch.model();
        d.temperature = orch.temperature();
        d.maxTokens = orch.maxTokens();
        d.prompt = orch.prompt().orElse(null);
      }
      nodes.add(d);
    }

    List<EdgeDescriptor> edges = new ArrayList<>();
    for (AgentGraphNode node : graph.nodes()) {
      for (String to : graph.successors(node.id())) {
        EdgeDescriptor e = new EdgeDescriptor();
        e.from = node.id();
        e.to = to;
        graph
            .edgeCondition(node.id(), to)
            .ifPresent(cond -> e.condition = "condition_" + node.id() + "_to_" + to);
        edges.add(e);
      }
    }

    return new AgentGraphTopology(nodes, edges, graph.endNodeId());
  }

  private TopologyJson toJsonModel() {
    TopologyJson m = new TopologyJson();
    m.version = version;
    m.nodes = new ArrayList<>(nodeDescriptors);
    m.edges = new ArrayList<>(edgeDescriptors);
    m.endNode = endNode;
    return m;
  }

  private static AgentGraphTopology fromModel(TopologyJson model) {
    List<NodeDescriptor> nodes = model.nodes != null ? model.nodes : List.of();
    List<EdgeDescriptor> edges = model.edges != null ? model.edges : List.of();
    return new AgentGraphTopology(nodes, edges, model.endNode);
  }

  NodeDescriptor findNode(String nodeId) {
    return nodeDescriptors.stream().filter(n -> n.id.equals(nodeId)).findFirst().orElse(null);
  }

  List<NodeDescriptor> nodeDescriptors() {
    return nodeDescriptors;
  }

  List<EdgeDescriptor> edgeDescriptors() {
    return edgeDescriptors;
  }

  String endNode() {
    return endNode;
  }

  @JsonInclude(JsonInclude.Include.NON_NULL)
  static class TopologyJson {
    public String version;
    public List<NodeDescriptor> nodes;
    public List<EdgeDescriptor> edges;
    public String endNode;
  }

  @JsonInclude(JsonInclude.Include.NON_NULL)
  static class NodeDescriptor {
    public String id;
    public String type; // "leaf" or "orchestrator"
    public String description;
    public String prompt;
    // leaf-specific
    public int maxTurns = 10;
    // orchestrator-specific
    public int maxOrchestratorTurns = 5;
    public int maxAgentCalls = 10;
    public boolean allowParallel = true;
    // common
    public String model;
    public Double temperature;
    public Integer maxTokens;
  }

  @JsonInclude(JsonInclude.Include.NON_NULL)
  static class EdgeDescriptor {
    public String from;
    public String to;
    public String condition; // null = unconditional; non-null = condition name reference
  }

  /** Connects topology structure with runtime implementations to produce an {@link AgentGraph}. */
  public static final class WireBuilder {

    private final AgentGraphTopology topology;
    private final Map<String, AgentGraphNode> wiredNodes = new LinkedHashMap<>();
    private final Map<String, EdgeCondition> conditions = new LinkedHashMap<>();

    private WireBuilder(AgentGraphTopology topology) {
      this.topology = topology;
    }

    /**
     * Wires a leaf node with its runtime catalog and runner.
     *
     * @param nodeId the node ID as declared in the topology
     * @param catalog the query catalog
     * @param runner the query runner
     * @return this builder
     */
    public WireBuilder leafNode(String nodeId, QueryCatalog catalog, QueryRunner runner) {
      return leafNode(nodeId, catalog, runner, ignored -> {});
    }

    /**
     * Wires a leaf node with per-node overrides on top of topology defaults.
     *
     * @param nodeId the node ID
     * @param catalog the query catalog
     * @param runner the query runner
     * @param overrides additional builder overrides
     * @return this builder
     */
    public WireBuilder leafNode(
        String nodeId,
        QueryCatalog catalog,
        QueryRunner runner,
        Consumer<LeafAgentNode.Builder> overrides) {
      NodeDescriptor d = getDescriptor(nodeId, "leaf");
      LeafAgentNode.Builder b =
          LeafAgentNode.builder()
              .id(nodeId)
              .description(d.description)
              .catalog(catalog)
              .runner(runner)
              .maxTurns(d.maxTurns > 0 ? d.maxTurns : 10);
      if (d.prompt != null) b.prompt(d.prompt);
      if (d.model != null) b.model(d.model);
      if (d.temperature != null) b.temperature(d.temperature);
      if (d.maxTokens != null) b.maxTokens(d.maxTokens);
      overrides.accept(b);
      wiredNodes.put(nodeId, b.build());
      return this;
    }

    /**
     * Wires an orchestrator node with its sub-agent registry.
     *
     * @param nodeId the node ID as declared in the topology
     * @param subAgents the registry of sub-agents
     * @return this builder
     */
    public WireBuilder orchestratorNode(String nodeId, AgentRegistry subAgents) {
      return orchestratorNode(nodeId, subAgents, ignored -> {});
    }

    /**
     * Wires an orchestrator node with per-node overrides.
     *
     * @param nodeId the node ID
     * @param subAgents the registry of sub-agents
     * @param overrides additional builder overrides
     * @return this builder
     */
    public WireBuilder orchestratorNode(
        String nodeId, AgentRegistry subAgents, Consumer<OrchestratorGraphNode.Builder> overrides) {
      NodeDescriptor d = getDescriptor(nodeId, "orchestrator");
      OrchestratorGraphNode.Builder b =
          OrchestratorGraphNode.builder()
              .id(nodeId)
              .description(d.description)
              .subAgents(subAgents)
              .maxOrchestratorTurns(d.maxOrchestratorTurns > 0 ? d.maxOrchestratorTurns : 5)
              .maxAgentCalls(d.maxAgentCalls > 0 ? d.maxAgentCalls : 10)
              .allowParallel(d.allowParallel);
      if (d.prompt != null) b.prompt(d.prompt);
      if (d.model != null) b.model(d.model);
      if (d.temperature != null) b.temperature(d.temperature);
      if (d.maxTokens != null) b.maxTokens(d.maxTokens);
      overrides.accept(b);
      wiredNodes.put(nodeId, b.build());
      return this;
    }

    /**
     * Registers a named edge condition referenced in the topology's conditional edges.
     *
     * @param name the condition name as it appears in topology edge descriptors
     * @param condition the condition implementation
     * @return this builder
     */
    public WireBuilder condition(String name, EdgeCondition condition) {
      Objects.requireNonNull(name, "condition name must not be null");
      Objects.requireNonNull(condition, "condition must not be null");
      conditions.put(name, condition);
      return this;
    }

    /**
     * Builds the {@link AgentGraph}.
     *
     * @return a fully validated graph
     * @throws IllegalStateException if any declared node has not been wired
     */
    public AgentGraph build() {
      for (NodeDescriptor d : topology.nodeDescriptors()) {
        if (!wiredNodes.containsKey(d.id)) {
          throw new IllegalStateException(
              "Node '"
                  + d.id
                  + "' declared in topology has not been wired. "
                  + "Call .leafNode() or .orchestratorNode() for every node.");
        }
      }

      AgentGraph.Builder gb = AgentGraph.builder();
      wiredNodes.values().forEach(gb::node);

      for (EdgeDescriptor e : topology.edgeDescriptors()) {
        if (e.condition == null) {
          gb.edge(e.from, e.to);
        } else {
          EdgeCondition cond = conditions.get(e.condition);
          if (cond == null) {
            throw new IllegalStateException(
                "Conditional edge from '"
                    + e.from
                    + "' to '"
                    + e.to
                    + "' references condition '"
                    + e.condition
                    + "' which has not been registered. Call .condition(\""
                    + e.condition
                    + "\", ...).");
          }
          gb.conditionalEdge(e.from, e.to, cond);
        }
      }

      if (topology.endNode() != null) {
        gb.endNode(topology.endNode());
      }

      return gb.build();
    }

    private NodeDescriptor getDescriptor(String nodeId, String expectedType) {
      NodeDescriptor d = topology.findNode(nodeId);
      if (d == null) {
        throw new IllegalArgumentException("No node '" + nodeId + "' found in topology");
      }
      if (!expectedType.equals(d.type)) {
        throw new IllegalArgumentException(
            "Node '"
                + nodeId
                + "' is declared as '"
                + d.type
                + "' in topology, not '"
                + expectedType
                + "'");
      }
      return d;
    }
  }
}
