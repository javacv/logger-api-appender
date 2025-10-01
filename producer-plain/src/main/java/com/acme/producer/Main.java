package com.acme.producer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Main {
  private static final Logger log = LoggerFactory.getLogger(Main.class);
  public static void main(String[] args) throws Exception {
    for (int i = 0; i < 30; i++) log.info("hello {}", i);
    Thread.sleep(1200); // give async flush time
    log.info("done.");
  }
}
