package com.aytmatech.querier.ai.agent;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.Select;
import com.aytmatech.querier.annotation.Table;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class AgentResultTest {

  @Table("customers")
  static class Customer {
    public String getName() {
      return null;
    }

    public int getId() {
      return 0;
    }
  }

  @Test
  void isValidWhenAnswerPresentAndNoIssues() {
    AgentResult result = AgentResult.builder().prompt("q").answer("42").build();
    assertTrue(result.isValid());
    assertEquals("42", result.answer().orElseThrow());
  }

  @Test
  void isInvalidWithNoAnswer() {
    AgentResult result = AgentResult.builder().prompt("q").build();
    assertFalse(result.isValid());
    assertTrue(result.answer().isEmpty());
  }

  @Test
  void isInvalidWhenIssuePresent() {
    AgentResult result = AgentResult.builder().prompt("q").issue("error").build();
    assertFalse(result.isValid());
    assertEquals(1, result.issues().size());
  }

  @Test
  void turnsAreOrderedAndUnmodifiable() {
    Select q = Select.builder().select(Customer::getName).select(Customer::getId).build();
    AgentTurn t1 = new AgentTurn("toolA", Map.of("x", 1), q, List.of(Map.of("v", 10)));
    AgentTurn t2 = new AgentTurn("toolB", Map.of("y", 2), q, List.of());
    AgentResult result = AgentResult.builder().prompt("q").turn(t1).turn(t2).build();
    assertEquals(2, result.turns().size());
    assertEquals("toolA", result.turns().get(0).toolName());
    assertEquals("toolB", result.turns().get(1).toolName());
    assertThrows(UnsupportedOperationException.class, () -> result.turns().add(t1));
  }

  @Test
  void blankIssuesAreIgnored() {
    AgentResult result = AgentResult.builder().prompt("q").issue("").issue(null).build();
    assertTrue(result.issues().isEmpty());
  }
}
