package com.aytmatech.querier.ai.orchestration;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

class OrchestrationContextTest {

  @Test
  void emptyReturnsCanonicalSingleton() {
    assertSame(OrchestrationContext.empty(), OrchestrationContext.empty());
    assertTrue(OrchestrationContext.empty().isEmpty());
  }

  @Test
  void builderAccumulatesEntries() {
    OrchestrationContext ctx =
        OrchestrationContext.builder().put("year", "2024").put("region", "EMEA").build();
    assertFalse(ctx.isEmpty());
    assertEquals("2024", ctx.get("year").orElseThrow());
    assertEquals("EMEA", ctx.get("region").orElseThrow());
  }

  @Test
  void getReturnsEmptyForMissingKey() {
    assertTrue(OrchestrationContext.builder().put("k", "v").build().get("missing").isEmpty());
  }

  @Test
  void toPromptTextIsEmptyWhenContextEmpty() {
    assertEquals("", OrchestrationContext.empty().toPromptText());
  }

  @Test
  void toPromptTextContainsAllEntries() {
    OrchestrationContext ctx =
        OrchestrationContext.builder().put("fiscal_year", "2024").put("region", "EMEA").build();
    String text = ctx.toPromptText();
    assertTrue(text.contains("[EXECUTION CONTEXT]"));
    assertTrue(text.contains("fiscal_year: 2024"));
    assertTrue(text.contains("region: EMEA"));
    assertTrue(text.contains("[/EXECUTION CONTEXT]"));
  }

  @Test
  void plusCreatesNewContextWithAddedEntry() {
    OrchestrationContext original = OrchestrationContext.builder().put("a", "1").build();
    OrchestrationContext enriched = original.plus("b", "2");

    // Original unchanged
    assertTrue(original.get("b").isEmpty());
    // Enriched has both
    assertEquals("1", enriched.get("a").orElseThrow());
    assertEquals("2", enriched.get("b").orElseThrow());
  }

  @Test
  void plusReplacesExistingKey() {
    OrchestrationContext ctx = OrchestrationContext.builder().put("x", "old").build();
    OrchestrationContext updated = ctx.plus("x", "new");
    assertEquals("new", updated.get("x").orElseThrow());
    assertEquals("old", ctx.get("x").orElseThrow()); // original unchanged
  }

  @Test
  void plusRejectsNullKey() {
    assertThrows(NullPointerException.class, () -> OrchestrationContext.empty().plus(null, "v"));
  }

  @Test
  void plusRejectsBlankKey() {
    assertThrows(
        IllegalArgumentException.class, () -> OrchestrationContext.empty().plus("  ", "v"));
  }

  @Test
  void emptyBuilderReturnsSingleton() {
    assertSame(OrchestrationContext.empty(), OrchestrationContext.builder().build());
  }

  @Test
  void entriesAreUnmodifiable() {
    OrchestrationContext ctx = OrchestrationContext.builder().put("k", "v").build();
    assertThrows(UnsupportedOperationException.class, () -> ctx.entries().put("x", "y"));
  }

  @Test
  void insertionOrderPreservedInPromptText() {
    OrchestrationContext ctx =
        OrchestrationContext.builder()
            .put("first", "1")
            .put("second", "2")
            .put("third", "3")
            .build();
    String text = ctx.toPromptText();
    assertTrue(text.indexOf("first") < text.indexOf("second"));
    assertTrue(text.indexOf("second") < text.indexOf("third"));
  }
}
