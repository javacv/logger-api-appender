package com.acme.receiver;

import com.acme.receiver.dto.LogItem;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/logs")
public class LogController {
  private static final Logger log = LoggerFactory.getLogger(LogController.class);

  @PostMapping("/bulk")
  @ResponseStatus(HttpStatus.ACCEPTED)
  public void ingest(@RequestBody List<LogItem> items) {
    log.info("Receiver got {} items", items.size());
    for (LogItem it : items) {
      log.info("*************[{}][{}][{}] {} (logger={}, host={}, thread={})",
              it.app(), it.env(), it.level(), it.message(), it.logger(), it.host(), it.thread());
    }
  }
}
