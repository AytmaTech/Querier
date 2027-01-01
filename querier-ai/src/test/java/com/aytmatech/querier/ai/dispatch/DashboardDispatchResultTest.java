package com.aytmatech.querier.ai.dispatch;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

class DashboardDispatchResultTest {

  @Test
  void isInvalidWithNoIssuesButNoDashboard() {
    DashboardDispatchResult result = DashboardDispatchResult.builder().prompt("p").build();
    assertFalse(result.isValid());
    assertTrue(result.dashboard().isEmpty());
  }

  @Test
  void isInvalidWhenIssuePresent() {
    DashboardDispatchResult result =
        DashboardDispatchResult.builder().prompt("p").issue("widget failed").build();
    assertFalse(result.isValid());
    assertEquals(1, result.issues().size());
  }

  @Test
  void issuesListIsUnmodifiable() {
    DashboardDispatchResult result =
        DashboardDispatchResult.builder().prompt("p").issue("e1").issue("e2").build();
    assertThrows(UnsupportedOperationException.class, () -> result.issues().add("e3"));
  }

  @Test
  void interpretationNoteIsOptional() {
    assertTrue(
        DashboardDispatchResult.builder()
            .prompt("p")
            .interpretationNote("n")
            .build()
            .interpretationNote()
            .isPresent());
    assertFalse(
        DashboardDispatchResult.builder().prompt("p").build().interpretationNote().isPresent());
  }

  @Test
  void blankIssuesAreIgnored() {
    DashboardDispatchResult result =
        DashboardDispatchResult.builder().prompt("p").issue(null).issue("  ").build();
    assertTrue(result.issues().isEmpty());
  }
}
