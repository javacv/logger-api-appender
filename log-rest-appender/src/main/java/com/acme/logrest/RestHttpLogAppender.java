package com.acme.logrest;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.core.AppenderBase;
import com.fasterxml.jackson.databind.ObjectMapper;
import okhttp3.*;
import okhttp3.logging.HttpLoggingInterceptor;

import java.io.IOException;
import java.net.InetAddress;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

public class RestHttpLogAppender extends AppenderBase<ILoggingEvent> {

    private String endpointUrl;
    private String apiKey;
    private String appName = "unknown-app";
    private String environment = "local";
    private int batchSize = 50;
    private int queueCapacity = 10_000;
    private long flushIntervalMs = 2_000;
    private int maxRetries = 5;
    private long baseBackoffMs = 200;
    private boolean eagerFlush = false;
    private boolean wireLog = false;

    private final ObjectMapper mapper = new ObjectMapper();
    private BlockingQueue<Map<String, Object>> queue;
    private final AtomicBoolean running = new AtomicBoolean(false);

    private OkHttpClient httpClient;
    private ScheduledExecutorService scheduler;
    private String hostname = "unknown-host";

    public void setEndpointUrl(String endpointUrl) { this.endpointUrl = endpointUrl; }
    public void setApiKey(String apiKey) { this.apiKey = apiKey; }
    public void setAppName(String appName) { this.appName = appName; }
    public void setEnvironment(String environment) { this.environment = environment; }
    public void setBatchSize(int batchSize) { this.batchSize = batchSize; }
    public void setQueueCapacity(int queueCapacity) { this.queueCapacity = queueCapacity; }
    public void setFlushIntervalMs(long flushIntervalMs) { this.flushIntervalMs = flushIntervalMs; }
    public void setMaxRetries(int maxRetries) { this.maxRetries = maxRetries; }
    public void setBaseBackoffMs(long baseBackoffMs) { this.baseBackoffMs = baseBackoffMs; }
    public void setEagerFlush(boolean eagerFlush) { this.eagerFlush = eagerFlush; }
    public void setWireLog(boolean wireLog) { this.wireLog = wireLog; }

    @Override
    public void start() {
        if (endpointUrl == null || endpointUrl.isBlank()) {
            addError("RestHttpLogAppender endpointUrl is required.");
            return;
        }
        this.queue = new ArrayBlockingQueue<>(queueCapacity);

        OkHttpClient.Builder builder = new OkHttpClient.Builder()
                .callTimeout(java.time.Duration.ofSeconds(10));
        if (wireLog) {
            HttpLoggingInterceptor httpLog = new HttpLoggingInterceptor(msg -> addInfo("OKHTTP " + msg));
            httpLog.setLevel(HttpLoggingInterceptor.Level.BASIC);
            builder.addInterceptor(httpLog);
        }
        httpClient = builder.build();

        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "rest-log-sender");
            t.setDaemon(true);
            return t;
        });
        try { hostname = InetAddress.getLocalHost().getHostName(); } catch (Exception ignored) {}
        running.set(true);
        scheduler.scheduleAtFixedRate(this::flushSafely, flushIntervalMs, flushIntervalMs, TimeUnit.MILLISECONDS);

        addInfo("RestHttpLogAppender started endpoint=" + endpointUrl +
                " app=" + appName + " env=" + environment +
                " batchSize=" + batchSize + " flushIntervalMs=" + flushIntervalMs +
                " eagerFlush=" + eagerFlush + " wireLog=" + wireLog);
        super.start();
    }

    @Override
    public void stop() {
        running.set(false);
        super.stop();
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
        flushSafely();
        addInfo("RestHttpLogAppender stopped (final flush attempted)");
    }

    @Override
    protected void append(ILoggingEvent event) {
        if (!running.get()) return;
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("timestamp", Instant.ofEpochMilli(event.getTimeStamp()).toString());
        payload.put("level", levelName(event.getLevel()));
        payload.put("logger", event.getLoggerName());
        payload.put("thread", event.getThreadName());
        payload.put("message", event.getFormattedMessage());
        payload.put("mdc", event.getMDCPropertyMap());
        payload.put("app", appName);
        payload.put("env", environment);
        payload.put("host", hostname);

        IThrowableProxy tp = event.getThrowableProxy();
        if (tp != null) {
            Map<String, Object> ex = new LinkedHashMap<>();
            ex.put("type", tp.getClassName());
            ex.put("message", tp.getMessage());
            List<String> stack = new ArrayList<>();
            var stea = tp.getStackTraceElementProxyArray();
            if (stea != null) {
                for (var step : stea) stack.add(step.getSTEAsString());
            }
            ex.put("stack", stack);
            payload.put("exception", ex);
        }

        if (!queue.offer(payload)) {
            queue.poll();
            queue.offer(payload);
        }

        if (eagerFlush || queue.size() >= batchSize) {
            scheduler.execute(this::flushSafely);
        }
    }

    private void flushSafely() {
        try { flush(); } catch (Exception e) { addError("Flush failed", e); }
    }

    private void flush() throws IOException, InterruptedException {
        if (queue == null || queue.isEmpty()) return;
        List<Map<String, Object>> batch = new ArrayList<>(batchSize);
        queue.drainTo(batch, batchSize);
        if (batch.isEmpty()) return;

        byte[] json = mapper.writeValueAsBytes(batch);
        RequestBody body = RequestBody.create(json, MediaType.parse("application/json"));
        Request.Builder rb = new Request.Builder().url(endpointUrl).post(body);
        if (apiKey != null && !apiKey.isBlank()) {
            rb.addHeader("Authorization", "Bearer " + apiKey);
        }
        rb.addHeader("Content-Type", "application/json");

        Request req = rb.build();
        int attempt = 0;
        while (attempt <= maxRetries) {
            try (Response resp = httpClient.newCall(req).execute()) {
                if (resp.isSuccessful()) {
                    addInfo("Pushed " + batch.size() + " log items: HTTP " + resp.code());
                    return;
                }
                int code = resp.code();
                if (code >= 400 && code < 500 && code != 429) {
                    addError("Log push failed (not retried) HTTP " + code + " " + resp.message());
                    return;
                }
                addInfo("Retryable failure HTTP " + code + " " + resp.message());
            } catch (IOException ioe) {
                addInfo("Network error on push (will retry): " + ioe.getMessage());
            }
            long sleep = (long) (baseBackoffMs * Math.pow(2, attempt));
            Thread.sleep(Math.min(sleep, 10_000));
            attempt++;
        }
        for (Map<String, Object> e : batch) {
            if (!queue.offer(e)) break;
        }
        addError("Exhausted retries, batch re-queued (may be dropped under pressure)");
    }

    private static String levelName(Level level) {
        if (level == null) return "INFO";
        return switch (level.toInt()) {
            case Level.ERROR_INT -> "ERROR";
            case Level.WARN_INT  -> "WARN";
            case Level.INFO_INT  -> "INFO";
            case Level.DEBUG_INT -> "DEBUG";
            default -> "TRACE";
        };
    }
}
