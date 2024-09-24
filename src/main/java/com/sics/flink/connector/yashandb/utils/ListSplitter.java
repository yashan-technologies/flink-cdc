package com.sics.flink.connector.yashandb.utils;

import java.util.ArrayList;
import java.util.List;

public class ListSplitter {
  public static <T> List<List<T>> splitList(List<T> list, int size) {
    List<List<T>> result = new ArrayList<>();

    if (list == null || list.isEmpty() || size <= 0) {
      return result;
    }

    int listSize = list.size();
    for (int i = 0; i < listSize; i += size) {
      result.add(new ArrayList<>(list.subList(i, Math.min(listSize, i + size))));
    }

    return result;
  }
}
