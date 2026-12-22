package dev.closerecon.service;

import org.junit.jupiter.api.Test;

class BreakDetailsSchemaTest {
  @Test
  void everyDeclaredKindHasAValidExampleAndUnknownKindsFail() {
    BreakDetailsSchemaAssertions.assertEveryKindHasAValidExample();
  }
}
