package com.aytmatech.querier.ai.dispatch;

import static org.junit.jupiter.api.Assertions.*;

import com.aytmatech.querier.Select;
import com.aytmatech.querier.annotation.Table;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Map;
import org.junit.jupiter.api.Test;

class DispatchResultTest {

  @Table("orders")
  static class Order {
    public String getName() {
      return null;
    }

    public int getId() {
      return 0;
    }

    public LocalDate getOrderDate() {
      return null;
    }

    public BigDecimal getTotal() {
      return BigDecimal.ONE;
    }
  }

  @Test
  void isValidWhenQueryPresentAndNoIssues() {
    DispatchResult result =
        DispatchResult.builder()
            .prompt("p")
            .toolName("myTool")
            .query(
                Select.builder()
                    .select(Order::getName)
                    .select(Order::getId)
                    .from(Order.class)
                    .build())
            .build();
    assertTrue(result.isValid());
    assertTrue(result.query().isPresent());
    assertTrue(result.toolName().isPresent());
  }

  @Test
  void isInvalidWhenIssuePresent() {
    DispatchResult result =
        DispatchResult.builder().prompt("p").issue("something went wrong").build();
    assertFalse(result.isValid());
    assertEquals(1, result.issues().size());
    assertFalse(result.query().isPresent());
  }

  @Test
  void isInvalidWithNoQueryEvenWithNoIssues() {
    DispatchResult result = DispatchResult.builder().prompt("p").build();
    assertFalse(result.isValid());
  }

  @Test
  void argsAreStoredAndUnmodifiable() {
    DispatchResult result = DispatchResult.builder().prompt("p").args(Map.of("limit", 10)).build();
    assertEquals(10, result.args().get("limit"));
    assertThrows(UnsupportedOperationException.class, () -> result.args().put("x", 1));
  }

  @Test
  void interpretationNoteIsOptional() {
    DispatchResult withNote =
        DispatchResult.builder().prompt("p").interpretationNote("note").build();
    DispatchResult withoutNote = DispatchResult.builder().prompt("p").build();
    assertTrue(withNote.interpretationNote().isPresent());
    assertFalse(withoutNote.interpretationNote().isPresent());
  }

  @Test
  void issuesListIsUnmodifiable() {
    DispatchResult result =
        DispatchResult.builder().prompt("p").issue("err1").issue("err2").build();
    assertEquals(2, result.issues().size());
    assertThrows(UnsupportedOperationException.class, () -> result.issues().add("err3"));
  }

  @Test
  void blankIssuesAreIgnored() {
    DispatchResult result = DispatchResult.builder().prompt("p").issue("  ").issue(null).build();
    assertTrue(result.issues().isEmpty());
  }
}
