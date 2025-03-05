package com.sics.flink.connector.yashandb.utils;

import static org.junit.jupiter.api.Assertions.*;

import com.sics.flink.connector.yashandb.source.cdc.record.Operation;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Test case for {@link JsonUtils}. */
class JsonUtilsTest {

  // 测试基本类型
  @Test
  void testPrimitives() throws Exception {
    assertEquals("null", JsonUtils.toJson(null));
    assertEquals("true", JsonUtils.toJson(true));
    assertEquals("42", JsonUtils.toJson(42));
    assertEquals("3.14", JsonUtils.toJson(3.14));
  }

  // 测试字符串转义
  @Test
  void testStringEscaping() throws Exception {
    assertEquals("\"Hello\\n\\\"World\\\"\"", JsonUtils.toJson("Hello\n\"World\""));
    assertEquals("\"中文\"", JsonUtils.toJson("中文")); // 中文转 Unicode
    assertEquals("\"\\t\\\\Test\"", JsonUtils.toJson("\t\\Test"));
  }

  // 测试枚举
  @Test
  void testEnum() throws Exception {
    assertEquals("\"METADATA\"", JsonUtils.toJson(Operation.METADATA));
  }

  // 测试集合和数组
  @Test
  void testCollectionsAndArrays() throws Exception {
    List<Object> list = Arrays.asList(1, "test", true);
    assertEquals("[1,\"test\",true]", JsonUtils.toJson(list));

    int[] intArray = {1, 2, 3};
    assertEquals("[1,2,3]", JsonUtils.toJson(intArray));
  }

  // 测试 Map
  @Test
  void testMap() throws Exception {
    Map<String, Object> map = new HashMap<>();
    map.put("key", "value");
    map.put("num", 100);
    String json = JsonUtils.toJson(map);
    assertTrue(json.contains("\"key\":\"value\"") && json.contains("\"num\":100"));
  }

  static class User {
    private String name = "Alice";
    private int age = 25;
    public static String COUNTRY = "China"; // 静态字段
  }

  // 测试自定义对象（含静态字段）
  @Test
  void testCustomObject() throws Exception {

    User user = new User();
    assertEquals("{\"name\":\"Alice\",\"age\":25}", JsonUtils.toJson(user));
  }

  static class Address {
    String city = "北京";
  }

  static class User2 {
    Address address = new Address();
    List<Integer> scores = Arrays.asList(90, 85);
  }

  // 测试嵌套对象
  @Test
  void testNestedObject() throws Exception {
    String json = JsonUtils.toJson(new User2());
    assertEquals("{\"address\":{\"city\":\"北京\"},\"scores\":[90,85]}", json);
  }

  // 测试循环引用（预期抛出栈溢出错误）
  @Test
  void testCircularReference() {
    class Node {
      Node child;
    }
    Node node = new Node();
    node.child = node; // 循环引用

    assertThrows(
        StackOverflowError.class,
        () -> {
          JsonUtils.toJson(node);
        });
  }

  // 测试特殊类型（Charset）
  @Test
  void testCharset() throws Exception {
    assertEquals("\"UTF-8\"", JsonUtils.toJson(StandardCharsets.UTF_8));
  }
}
