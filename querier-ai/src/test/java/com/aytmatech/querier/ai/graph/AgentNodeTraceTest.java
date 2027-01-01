package com.aytmatech.querier.ai.graph;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.ai.agent.AgentResult;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class AgentNodeTraceTest {

  @Test
  void leafValidTrace() {
    AgentResult r = AgentResult.builder().prompt("p").answer("42").build();
    LeafNodeTrace t = new LeafNodeTrace("n1", r);
    assertEquals("n1", t.nodeId());
    assertTrue(t.isValid());
    assertEquals("42", t.answer().orElseThrow());
    assertTrue(t.issues().isEmpty());
  }

  @Test
  void leafFailedTrace() {
    AgentResult r = AgentResult.builder().prompt("p").issue("error").build();
    LeafNodeTrace t = new LeafNodeTrace("n1", r);
    assertFalse(t.isValid());
    assertFalse(t.issues().isEmpty());
    assertTrue(t.answer().isEmpty());
  }

  @Test
  void orchestratorValidTrace() {
    OrchestratorNodeTrace t =
        new OrchestratorNodeTrace("orch", List.of(), Optional.of("synthesis"));
    assertEquals("orch", t.nodeId());
    assertTrue(t.isValid());
    assertEquals("synthesis", t.answer().orElseThrow());
    assertTrue(t.issues().isEmpty());
  }

  @Test
  void orchestratorFailedTrace() {
    OrchestratorNodeTrace t = new OrchestratorNodeTrace("orch", List.of(), Optional.empty());
    assertFalse(t.isValid());
    assertEquals(1, t.issues().size());
    assertTrue(t.answer().isEmpty());
  }

  @Test
  void skippedTrace() {
    SkippedNodeTrace t = new SkippedNodeTrace("sk", "upstream failed");
    assertEquals("sk", t.nodeId());
    assertFalse(t.isValid());
    assertTrue(t.answer().isEmpty());
    assertTrue(t.issues().get(0).contains("upstream failed"));
  }

  @Test
  void patternMatchingOverSealedHierarchy() {
    AgentNodeTrace[] traces = {
      new LeafNodeTrace("l", AgentResult.builder().prompt("p").answer("a").build()),
      new OrchestratorNodeTrace("o", List.of(), Optional.of("ans")),
      new SkippedNodeTrace("s", "reason")
    };

    int leafCount = 0, orchCount = 0, skipCount = 0;
    for (AgentNodeTrace t : traces) {
      if (t instanceof LeafNodeTrace) {
        leafCount++;
      } else if (t instanceof OrchestratorNodeTrace) {
        orchCount++;
      } else if (t instanceof SkippedNodeTrace) {
        skipCount++;
      }
    }
    assertEquals(1, leafCount);
    assertEquals(1, orchCount);
    assertEquals(1, skipCount);
  }

  @Test
  void orchestratorTraceAgentCallsIsUnmodifiable() {
    OrchestratorNodeTrace t = new OrchestratorNodeTrace("o", List.of(), Optional.of("a"));
    assertThrows(UnsupportedOperationException.class, () -> t.agentCalls().add(null));
  }
}
