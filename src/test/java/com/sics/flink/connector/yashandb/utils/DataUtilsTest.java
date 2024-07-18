package com.sics.flink.connector.yashandb.utils;

import org.junit.Test;
import org.junit.jupiter.api.Assertions;

public class DataUtilsTest {

  @Test
  public void testLongToIntervalDay() {
    String s = DataUtils.longToIntervalDay(273906700000L);
    Assertions.assertEquals("3 4:5:6.7", s);
  }

  @Test
  public void testLongToIntervalYear() {
    String s = DataUtils.longToIntervalYear(36817200000000L);
    Assertions.assertEquals("1-2", s);
  }
}
