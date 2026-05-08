package com.sics.flink.connector.yashandb.utils;

import java.lang.reflect.Array;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.charset.Charset;
import java.text.SimpleDateFormat;
import java.util.Collection;
import java.util.Date;
import java.util.Map;

/** Convert class to json. */
public class JsonUtils {
  public static String toJson(Object obj) throws IllegalAccessException {
    if (obj == null) {
      return "null";
    }

    if (obj instanceof String) {
      return "\"" + escapeString((String) obj) + "\"";
    }

    if (obj instanceof Boolean || obj instanceof Number) {
      return obj.toString();
    }

    if (obj instanceof Collection) {
      return serializeCollection((Collection<?>) obj);
    }

    if (obj.getClass().isArray()) {
      return serializeArray(obj);
    }

    if (obj instanceof Map) {
      return serializeMap((Map<?, ?>) obj);
    }

    if (obj instanceof Date) {
      SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd");
      return "\"" + sdf.format((Date) obj) + "\"";
    }

    if (obj instanceof Enum) {
      return "\"" + ((Enum<?>) obj).name() + "\"";
    }

    if (obj instanceof Charset) {
      return "\"" + escapeString(((Charset) obj).name()) + "\"";
    }

    return serializeObject(obj);
  }

  // 处理字符串转义
  private static String escapeString(String value) {
    return value
        .replace("\\", "\\\\")
        .replace("\"", "\\\"")
        .replace("\b", "\\b")
        .replace("\f", "\\f")
        .replace("\n", "\\n")
        .replace("\r", "\\r")
        .replace("\t", "\\t");
  }

  // 处理集合（List/Set）
  private static String serializeCollection(Collection<?> collection)
      throws IllegalAccessException {
    StringBuilder sb = new StringBuilder("[");
    boolean first = true;
    for (Object item : collection) {
      if (!first) {
        sb.append(",");
      }
      sb.append(toJson(item));
      first = false;
    }
    return sb.append("]").toString();
  }

  // 处理数组
  private static String serializeArray(Object array) throws IllegalAccessException {
    StringBuilder sb = new StringBuilder("[");
    int length = Array.getLength(array);
    for (int i = 0; i < length; i++) {
      if (i > 0) {
        sb.append(",");
      }
      sb.append(toJson(Array.get(array, i)));
    }
    return sb.append("]").toString();
  }

  // 处理 Map
  private static String serializeMap(Map<?, ?> map) throws IllegalAccessException {
    StringBuilder sb = new StringBuilder("{");
    boolean first = true;
    for (Map.Entry<?, ?> entry : map.entrySet()) {
      if (!first) {
        sb.append(",");
      }
      String key = entry.getKey().toString();
      Object value = entry.getValue();
      sb.append("\"").append(escapeString(key)).append("\":").append(toJson(value));
      first = false;
    }
    return sb.append("}").toString();
  }

  // 处理自定义对象（通过反射）
  private static String serializeObject(Object obj) throws IllegalAccessException {
    StringBuilder sb = new StringBuilder("{");
    Class<?> clazz = obj.getClass();
    Field[] fields = clazz.getDeclaredFields();
    boolean first = true;

    for (Field field : fields) {
      if (Modifier.isStatic(field.getModifiers())) {
        continue;
      }
      field.setAccessible(true);
      Object value = field.get(obj);
      String name = field.getName();

      if (!first) {
        sb.append(",");
      }
      sb.append("\"").append(escapeString(name)).append("\":").append(toJson(value));
      first = false;
    }

    return sb.append("}").toString();
  }
}
