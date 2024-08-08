package com.sics.flink.connector.yashandb.utils;

import java.math.BigDecimal;
import java.util.Collection;
import javax.annotation.Nullable;

public class DataUtils {

  private DataUtils() {}

  // The number of micro seconds for a time interval using the 365.25 / 12.0 formula for days per
  // month average.
  public static String longToIntervalDay(long totalMicroseconds) {
    // 273906700000L
    // 获取秒数
    // 微妙转成秒
    long microSeconds = totalMicroseconds % 1000000L;
    long data = totalMicroseconds / 1000000L;
    long seconds = data % 60;
    data /= 60;
    long minutes = data % 60;
    data /= 60;
    long hours = data % 24;
    long days = data / 24;
    return days + " " + hours + ":" + minutes + ":" + seconds + "." + microSeconds;
  }

  public static Long intervalDayToLong(@Nullable String intervalDay) {
    if (intervalDay == null) {
      return null;
    }
    // 将微秒转换为 Duration 对象
    String[] parts = intervalDay.split(" ");
    int days = Integer.parseInt(parts[0]);
    String[] timeParts = parts[1].split(":");
    int hours = Integer.parseInt(timeParts[0]);
    int minutes = Integer.parseInt(timeParts[1]);
    BigDecimal seconds = new BigDecimal(timeParts[2]);
    return days * 24 * 60 * 60 * 1000_000L
        + hours * 60 * 60 * 1000_000L
        + minutes * 60 * 1000_000L
        + seconds.multiply(BigDecimal.valueOf(1000_000L)).longValue();
  }

  public static Long intervalYearToLong(@Nullable String intervalYear) {
    // 将微秒转换为 Duration 对象
    if (intervalYear == null) {
      return null;
    }
    String[] parts = intervalYear.split("-");
    int years = Integer.parseInt(parts[0]);
    int months = Integer.parseInt(parts[1]);
    return years * 31_557_600_000_000L + months * 2_629_800_000_000L;
  }

  public static String longToIntervalYear(long totalMicroseconds) {
    // 将毫秒转换为年和月
    // 这里假设1年=365.25天，用于考虑闰年的影响
    // 将毫秒数转换为 Duration 对象31,536,000,000
    long mouths = totalMicroseconds / 2_629_800_000_000L;
    // 将 Duration 转换为年和月
    long years = mouths / 12;
    long months = mouths % 12; // 这里假设每个月是30天
    return years + "-" + months;
  }

  public static byte[] toArray(Collection<? extends Number> collection) {
    Object[] boxedArray = collection.toArray();
    int len = boxedArray.length;
    byte[] array = new byte[len];

    for (int i = 0; i < len; ++i) {

      array[i] = ((Number) boxedArray[i]).byteValue();
    }
    return array;
  }
}
