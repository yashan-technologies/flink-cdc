package com.sics.flink.connector.yashandb.event;

import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class YashanDBTransaction {
  private static final Logger LOGGER = LoggerFactory.getLogger(YashanDBTransaction.class);

  //    private final String transactionId;
  //    private final Scn startScn;
  //    private final Instant changeTime;
  //    private final String userName;

  private int numberOfEvents;
  private List<YstreamEvent> events;
}
