package com.sics.flink.connector.yashandb.internal.options;

import com.sics.flink.connector.yashandb.table.JdbcConnectorOptions;
import java.io.Serializable;
import org.apache.flink.configuration.ReadableConfig;

public class YstreamOptions implements Serializable {
  public static final String YSTREAM_OPTIONS_PREFIX = "ystream.";

  public static final YstreamOptions defaultOption =
      new YstreamOptions(
          JdbcConnectorOptions.YSTREAM_CHECKPOINT_INTERVAL.defaultValue(),
          JdbcConnectorOptions.YSTREAM_QUEUE_SIZE.defaultValue(),
          JdbcConnectorOptions.YSTREAM_CLIENT_RESPONSE_TIMEOUT.defaultValue(),
          JdbcConnectorOptions.YSTREAM_POLL_TIMEOUT.defaultValue(),
          JdbcConnectorOptions.YSTREAM_PARALLEL.defaultValue(),
          JdbcConnectorOptions.YSTREAM_TXN_AGE_SPILL_THRESHOLD.defaultValue(),
          JdbcConnectorOptions.YSTREAM_TXN_LCR_SPILL_THRESHOLD.defaultValue());

  private final Integer checkpointInterval;
  private final Integer queueSize;
  private final Integer clientResponseTimeout;
  private final Integer pollTimeout;
  private final Integer ystreamParallel;
  private final Integer txnAgeSpillThreshold;
  private final String txnLcrSpillThreshold;

  public YstreamOptions(
      Integer checkpointInterval,
      Integer queueSize,
      Integer clientResponseTimeout,
      Integer pollTimeout,
      Integer ystreamParallel,
      Integer txnAgeSpillThreshold,
      String txnLcrSpillThreshold) {
    this.checkpointInterval = checkpointInterval;
    this.queueSize = queueSize;
    this.clientResponseTimeout = clientResponseTimeout;
    this.pollTimeout = pollTimeout;
    this.ystreamParallel = ystreamParallel;
    this.txnAgeSpillThreshold = txnAgeSpillThreshold;
    this.txnLcrSpillThreshold = txnLcrSpillThreshold;
  }

  public static YstreamOptions getYstreamOptions(ReadableConfig readableConfig) {

    return new YstreamOptions(
        readableConfig.get(JdbcConnectorOptions.YSTREAM_CHECKPOINT_INTERVAL),
        readableConfig.get(JdbcConnectorOptions.YSTREAM_QUEUE_SIZE),
        readableConfig.get(JdbcConnectorOptions.YSTREAM_CLIENT_RESPONSE_TIMEOUT),
        readableConfig.get(JdbcConnectorOptions.YSTREAM_POLL_TIMEOUT),
        readableConfig.get(JdbcConnectorOptions.YSTREAM_PARALLEL),
        readableConfig.get(JdbcConnectorOptions.YSTREAM_TXN_AGE_SPILL_THRESHOLD),
        readableConfig.get(JdbcConnectorOptions.YSTREAM_TXN_LCR_SPILL_THRESHOLD));
  }

  public Integer getCheckpointInterval() {
    return checkpointInterval;
  }

  public Integer getQueueSize() {
    return queueSize;
  }

  public Integer getClientResponseTimeout() {
    return clientResponseTimeout;
  }

  public Integer getPollTimeout() {
    return pollTimeout;
  }

  public Integer getYstreamParallel() {
    return ystreamParallel;
  }

  public Integer getTxnAgeSpillThreshold() {
    return txnAgeSpillThreshold;
  }

  public String getTxnLcrSpillThreshold() {
    return txnLcrSpillThreshold;
  }

  public static class Builder {
    private Integer checkpointInterval =
        JdbcConnectorOptions.YSTREAM_CHECKPOINT_INTERVAL.defaultValue();
    private Integer queueSize = JdbcConnectorOptions.YSTREAM_QUEUE_SIZE.defaultValue();
    private Integer clientResponseTimeout =
        JdbcConnectorOptions.YSTREAM_CLIENT_RESPONSE_TIMEOUT.defaultValue();
    private Integer pollTimeout = JdbcConnectorOptions.YSTREAM_POLL_TIMEOUT.defaultValue();
    private Integer ystreamParallel = JdbcConnectorOptions.YSTREAM_PARALLEL.defaultValue();
    private Integer txnAgeSpillThreshold =
        JdbcConnectorOptions.YSTREAM_TXN_AGE_SPILL_THRESHOLD.defaultValue();
    private String txnLcrSpillThreshold =
        JdbcConnectorOptions.YSTREAM_TXN_LCR_SPILL_THRESHOLD.defaultValue();

    public Builder checkpointInterval(Integer checkpointInterval) {
      this.checkpointInterval = checkpointInterval;
      return this;
    }

    public Builder queueSize(Integer queueSize) {
      this.queueSize = queueSize;
      return this;
    }

    public Builder clientResponseTimeout(Integer clientResponseTimeout) {
      this.clientResponseTimeout = clientResponseTimeout;
      return this;
    }

    public Builder pollTimeout(Integer pollTimeout) {
      this.pollTimeout = pollTimeout;
      return this;
    }

    public Builder ystreamParallel(Integer ystreamParallel) {
      this.ystreamParallel = ystreamParallel;
      return this;
    }

    public Builder txnAgeSpillThreshold(Integer txnAgeSpillThreshold) {
      this.txnAgeSpillThreshold = txnAgeSpillThreshold;
      return this;
    }

    public Builder txnLcrSpillThreshold(String txnLcrSpillThreshold) {
      this.txnLcrSpillThreshold = txnLcrSpillThreshold;
      return this;
    }

    public YstreamOptions build() {
      return new YstreamOptions(
          checkpointInterval,
          queueSize,
          clientResponseTimeout,
          pollTimeout,
          ystreamParallel,
          txnAgeSpillThreshold,
          txnLcrSpillThreshold);
    }
  }
}
