package com.sics.flink.connector.yashandb.source.cdc.ystream;

import java.util.Random;

public class RandomServerNameGenerator {
  private static final int DEFAULT_LENGTH = 10;
  private static final String CHARACTERS =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
  private static final Random random = new Random();

  // 随机字符串生成方法
  public static String generateRandomString(int length) {
    StringBuilder sb = new StringBuilder(length);
    // 生成指定长度的随机字符串
    for (int i = 0; i < length; i++) {
      int randomIndex = random.nextInt(CHARACTERS.length());
      sb.append(CHARACTERS.charAt(randomIndex));
    }
    return sb.toString();
  }

  // 随机字符串生成方法
  public static String generateRandomString() {
    return generateRandomString(DEFAULT_LENGTH);
  }
}
