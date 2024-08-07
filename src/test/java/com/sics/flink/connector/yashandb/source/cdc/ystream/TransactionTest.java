package com.sics.flink.connector.yashandb.source.cdc.ystream;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class TransactionTest {

  @Test
  void getTransactionId() {
    Transaction transaction = new Transaction("1", 1);
    Assertions.assertEquals("1", transaction.getTransactionId());
  }

  @Test
  void getNumberOfEvents() {
    Transaction transaction = new Transaction("1", 1);
    Assertions.assertEquals(0, transaction.getNumberOfEvents());
  }

  @Test
  void getEvents() {
    Transaction transaction = new Transaction("1", 1);
    Assertions.assertEquals(0, transaction.getEvents().size());
  }

  @Test
  void getScn() {
    Transaction transaction = new Transaction("1", 1);
    Assertions.assertEquals(1, transaction.getScn());
  }
}
