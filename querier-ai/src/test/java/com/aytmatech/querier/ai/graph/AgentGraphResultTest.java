package com.aytmatech.querier.ai.graph;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.ai.agent.AgentResult;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class AgentGraphResultTest {

  private static LeafNodeTrace validLeafTrace(String nodeId) {
    AgentResult result = AgentResult.builder().prompt("p").answer("answer for " + nodeId).build();
    return new LeafNodeTrace(nodeId, result);
  }

  private static LeafNodeTrace failedLeafTrace(String nodeId) {
    AgentResult result = AgentResult.builder().prompt("p").issue(nodeId + " failed").build();
    return new LeafNodeTrace(nodeId, result);
  }

  @Test
  void isValidWhenEndNodeIsValidAndNoIssues() {
    AgentGraphResult r =
        AgentGraphResult.builder()
            .prompt("q")
            .endNodeId("end")
            .trace(validLeafTrace("end"))
            .build();
    assertTrue(r.isValid());
    assertEquals("answer for end", r.answer().orElseThrow());
  }

  @Test
  void isInvalidWhenEndNodeFailed() {
    AgentGraphResult r =
        AgentGraphResult.builder()
            .prompt("q")
            .endNodeId("end")
            .trace(failedLeafTrace("end"))
            .build();
    assertFalse(r.isValid());
    assertTrue(r.answer().isEmpty());
  }

  @Test
  void isInvalidWhenExecutorIssuePresent() {
    AgentGraphResult r =
        AgentGraphResult.builder()
            .prompt("q")
            .endNodeId("end")
            .trace(validLeafTrace("end"))
            .issue("max turns exceeded")
            .build();
    assertFalse(r.isValid());
  }

  @Test
  void traceForFindsNodeById() {
    AgentGraphResult r =
        AgentGraphResult.builder()
            .prompt("q")
            .endNodeId("end")
            .trace(validLeafTrace("step1"))
            .trace(validLeafTrace("step2"))
            .trace(validLeafTrace("end"))
            .build();
    assertTrue(r.traceFor("step1").isPresent());
    assertTrue(r.traceFor("step2").isPresent());
    assertFalse(r.traceFor("missing").isPresent());
  }

  @Test
  void totalToolTurnsCountsLeafTurns() {
    AgentResult withTurns = AgentResult.builder().prompt("p").answer("a").build();
    // No actual turns in stub — just verify the counting logic works for empty turns
    AgentGraphResult r =
        AgentGraphResult.builder()
            .prompt("q")
            .endNodeId("n")
            .trace(new LeafNodeTrace("n", withTurns))
            .build();
    assertEquals(0, r.totalToolTurns()); // no AgentTurns in stub result
  }

  @Test
  void totalLeafAndOrchestratorCounts() {
    AgentGraphResult r =
        AgentGraphResult.builder()
            .prompt("q")
            .endNodeId("leaf2")
            .trace(validLeafTrace("leaf1"))
            .trace(new SkippedNodeTrace("skipped", "reason"))
            .trace(new OrchestratorNodeTrace("orch", List.of(), Optional.of("answer")))
            .trace(validLeafTrace("leaf2"))
            .build();
    assertEquals(2, r.totalLeafAgentRuns());
    assertEquals(1, r.totalOrchestratorRuns());
  }

  @Test
  void tracesListIsUnmodifiable() {
    AgentGraphResult r =
        AgentGraphResult.builder().prompt("q").endNodeId("n").trace(validLeafTrace("n")).build();
    assertThrows(UnsupportedOperationException.class, () -> r.traces().add(validLeafTrace("x")));
  }
}
