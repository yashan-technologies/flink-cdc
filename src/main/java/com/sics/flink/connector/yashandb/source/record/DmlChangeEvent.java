package com.sics.flink.connector.yashandb.source.record;

import java.util.Arrays;
import java.util.Map;

public class DmlChangeEvent implements ChangeEvent {
  private Operation operation;

  private Object[] newValues;
  private Object[] oldValues;

  public DmlChangeEvent(Operation operation, Object[] newValues, Object[] oldValues) {
    this.operation = operation;
    this.newValues = newValues;
    this.oldValues = oldValues;
  }

  @Override
  public Operation getOp() {
    return operation;
  }

  public Object[] getNewValues() {
    return newValues;
  }

  public void setNewValues(Object[] newValues) {
    this.newValues = newValues;
  }

  public Object[] getOldValues() {
    return oldValues;
  }

  @Override
  public String toString() {
    return "DmlChangeEvent{"
        + "operation="
        + operation
        + ", newValues="
        + Arrays.toString(newValues)
        + ", oldValues="
        + Arrays.toString(oldValues)
        + '}';
  }
}
