package com.sics.flink.connector.yashandb.utils;

import org.junit.Test;
import org.junit.jupiter.api.Assertions;

public class DataUtilsTest {

  @Test
  public void testLongToIntervalDay() {
    String s = DataUtils.longToIntervalDay(273906700000L);
    Assertions.assertEquals("3 4:5:6.700000", s);
  }

  @Test
  public void testLongToIntervalYear() {
    String s = DataUtils.longToIntervalYear(36817200000000L);
    Assertions.assertEquals("1-2", s);
  }

  @Test
  public void testIntervalDayToLong() {
    Long aLong = DataUtils.intervalDayToLong("3 4:5:6.7");
    Assertions.assertEquals(273906700000L, aLong);
    Long aLong1 = DataUtils.intervalDayToLong("+50 10:30:59.999999");
    Assertions.assertEquals(4357859999999L, aLong1);
    Assertions.assertEquals("50 10:30:59.999999", DataUtils.longToIntervalDay(aLong1));
  }

  @Test
  public void testIntervalYearToLong() {
    Long aLong = DataUtils.intervalYearToLong("1-2");
    Assertions.assertEquals(36817200000000L, aLong);
    Long aLong1 = DataUtils.intervalYearToLong("+1000-10");
    Assertions.assertEquals(31583898000000000L, aLong1);
    Assertions.assertEquals("1000-10", DataUtils.longToIntervalYear(aLong1));
  }
}
