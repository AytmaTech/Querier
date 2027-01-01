package com.aytmatech.querier.ai.catalog;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Optional;
import org.junit.jupiter.api.Test;

class ToolParameterValidatorTest {

  @Test
  void ofPassesWhenPredicateIsTrue() {
    ToolParameterValidator<Integer> v =
        ToolParameterValidator.of(n -> n > 0 && n <= 100, "must be 1-100");
    assertEquals(Optional.empty(), v.validate(50));
  }

  @Test
  void ofFailsWithMessageWhenPredicateIsFalse() {
    ToolParameterValidator<Integer> v =
        ToolParameterValidator.of(n -> n > 0 && n <= 100, "must be 1-100");
    assertEquals(Optional.of("must be 1-100"), v.validate(0));
    assertEquals(Optional.of("must be 1-100"), v.validate(101));
  }

  @Test
  void lambdaValidatorCanReturnCustomMessages() {
    ToolParameterValidator<String> v =
        value -> value.length() >= 3 ? Optional.empty() : Optional.of("too short: " + value);
    assertEquals(Optional.empty(), v.validate("hello"));
    assertEquals(Optional.of("too short: hi"), v.validate("hi"));
  }

  @Test
  void multipleValidatorsAreIndependent() {
    ToolParameterValidator<Integer> positiveCheck =
        ToolParameterValidator.of(n -> n > 0, "must be positive");
    ToolParameterValidator<Integer> rangeCheck =
        ToolParameterValidator.of(n -> n <= 100, "must be <= 100");

    assertEquals(Optional.empty(), positiveCheck.validate(50));
    assertEquals(Optional.empty(), rangeCheck.validate(50));
    assertEquals(Optional.of("must be positive"), positiveCheck.validate(-1));
    assertEquals(Optional.of("must be <= 100"), rangeCheck.validate(200));
  }
}
