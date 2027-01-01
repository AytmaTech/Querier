package com.aytmatech.querier.ai;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Map;
import org.junit.jupiter.api.Test;

class AiResponseTest {

  @Test
  void build_text_isStored() {
    AiResponse resp = AiResponse.builder().text("hello").build();
    assertEquals("hello", resp.text());
  }

  @Test
  void build_structuredContent_isStored() {
    AiResponse resp = AiResponse.builder().structuredContent("{\"key\":\"val\"}").build();
    assertEquals("{\"key\":\"val\"}", resp.structuredContent());
  }

  @Test
  void build_finishReason_isStored() {
    AiResponse resp = AiResponse.builder().finishReason("stop").build();
    assertEquals("stop", resp.finishReason());
  }

  @Test
  void build_inputTokens_isStored() {
    AiResponse resp = AiResponse.builder().inputTokens(100).build();
    assertEquals(100, resp.inputTokens());
  }

  @Test
  void build_outputTokens_isStored() {
    AiResponse resp = AiResponse.builder().outputTokens(50).build();
    assertEquals(50, resp.outputTokens());
  }

  @Test
  void build_missingFields_haveNullOrZeroDefaults() {
    AiResponse resp = AiResponse.builder().text("hi").build();
    // finishReason() returns String (null when not set, not Optional)
    assertNull(resp.finishReason());
    assertEquals(0, resp.inputTokens());
    assertEquals(0, resp.outputTokens());
  }

  @Test
  void hasToolCalls_returnsFalseWhenNoToolCallsAdded() {
    AiResponse resp = AiResponse.builder().text("plain answer").build();
    assertFalse(resp.hasToolCalls());
    assertTrue(resp.toolCalls().isEmpty());
  }

  @Test
  void hasToolCalls_returnsTrueWhenToolCallAdded() {
    AiResponse resp =
        AiResponse.builder().toolCall("call_1", "myTool", Map.of("param", "value")).build();
    assertTrue(resp.hasToolCalls());
    assertEquals(1, resp.toolCalls().size());
  }

  @Test
  void toolCalls_recordPreservesAllFields() {
    AiResponse resp =
        AiResponse.builder().toolCall("call_abc", "topCustomers", Map.of("limit", 5)).build();

    AiResponse.ToolCall tc = resp.toolCalls().get(0);
    assertEquals("call_abc", tc.id());
    assertEquals("topCustomers", tc.name());
    assertEquals(5, tc.arguments().get("limit"));
  }

  @Test
  void toolCalls_multipleCallsPreserveOrder() {
    AiResponse resp =
        AiResponse.builder()
            .toolCall("id_1", "toolA", Map.of("x", 1))
            .toolCall("id_2", "toolB", Map.of("y", 2))
            .build();

    assertTrue(resp.hasToolCalls());
    assertEquals(2, resp.toolCalls().size());
    assertEquals("toolA", resp.toolCalls().get(0).name());
    assertEquals("toolB", resp.toolCalls().get(1).name());
  }

  @Test
  void toolCalls_listIsUnmodifiable() {
    AiResponse resp = AiResponse.builder().toolCall("id_1", "tool", Map.of()).build();
    assertThrows(
        UnsupportedOperationException.class,
        () -> resp.toolCalls().add(new AiResponse.ToolCall("x", "y", Map.of())));
  }

  @Test
  void toolCall_argumentsAreUnmodifiable() {
    AiResponse resp = AiResponse.builder().toolCall("id_1", "tool", Map.of("k", "v")).build();
    assertThrows(
        UnsupportedOperationException.class,
        () -> resp.toolCalls().get(0).arguments().put("new_key", "new_val"));
  }

  @Test
  void emptyBuilder_hasNoToolCallsAndNullText() {
    AiResponse resp = AiResponse.builder().build();
    assertNull(resp.text());
    assertNull(resp.structuredContent());
    assertFalse(resp.hasToolCalls());
    assertTrue(resp.toolCalls().isEmpty());
  }
}
