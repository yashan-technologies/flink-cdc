package com.sics.flink.connector.yashandb.utils;

import java.time.Duration;

public class DataUtils {

  private DataUtils() {}

  // The number of micro seconds for a time interval using the 365.25 / 12.0 formula for days per
  // month average.
  public static String longToIntervalDay(long totalMicroseconds) {
    // 将微秒转换为 Duration 对象
    Duration duration = Duration.ofNanos(totalMicroseconds * 1000);

    // 获取天数
    long days = duration.toDays();
    duration = duration.minusDays(days);

    // 获取小时数
    long hours = duration.toHours();
    duration = duration.minusHours(hours);

    // 获取分钟数
    long minutes = duration.toMinutes();
    duration = duration.minusMinutes(minutes);

    // 获取秒数
    double seconds = duration.toMillis() / 1000.0;
    return days + " " + hours + ":" + minutes + ":" + seconds;
  }

  public static String longToIntervalYear(long totalMicroseconds) {
    // 将毫秒转换为年和月
    // 这里假设1年=365.25天，用于考虑闰年的影响
    // 将毫秒数转换为 Duration 对象31,536,000,000
    Duration duration = Duration.ofNanos(totalMicroseconds * 1000);
    // 将 Duration 转换为年和月
    long years = duration.toDays() / 365;
    long months = (duration.toDays() % 365) / 30; // 这里假设每个月是30天
    return years + "-" + months;
  }
}
