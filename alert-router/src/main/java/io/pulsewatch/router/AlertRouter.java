package io.pulsewatch.router;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;
import reactor.kafka.receiver.KafkaReceiver;
import reactor.kafka.receiver.ReceiverOptions;
import reactor.kafka.receiver.ReceiverRecord;
import reactor.util.retry.Retry;

import javax.annotation.PreDestroy;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.TimeUnit;

/**
 * Consumes scored events reactively, filters by event score, assigns severity,
 * clusters alerts into incidents and fans them out to SSE subscribers.
 * Backpressure: records are processed with bounded concurrency and offsets are
 * acknowledged only after routing; slow SSE clients get a bounded buffer.
 */
@Service
public class AlertRouter {
    private static final Logger log = LoggerFactory.getLogger(AlertRouter.class);
    private static final Map<String, Double> CATEGORY_WEIGHT = Map.of(
            "violence", 1.0, "earthquake", 0.95, "fire", 0.85, "flood", 0.8, "accident", 0.75, "outage", 0.6);
    private static final int RECENT_LIMIT = 300;

    private final ObjectMapper mapper = new ObjectMapper();
    private final MeterRegistry metrics;
    private final Timer e2eTimer;
    private final Sinks.Many<Alert> alertSink = Sinks.many().multicast().onBackpressureBuffer(1024, false);
    private final Deque<Alert> recent = new ConcurrentLinkedDeque<>();
    private final Map<String, Incident> incidents = new ConcurrentHashMap<>();

    @Value("${pulsewatch.kafka-brokers}") String brokers;
    @Value("${pulsewatch.topic}") String topic;
    @Value("${pulsewatch.min-event-score}") double minScore;
    @Value("${pulsewatch.incident-window-minutes}") long windowMinutes;

    private Disposable subscription;

    public AlertRouter(MeterRegistry metrics) {
        this.metrics = metrics;
        this.e2eTimer = Timer.builder("pulsewatch_ingest_to_alert").publishPercentiles(0.5, 0.95, 0.99).register(metrics);
    }

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        Map<String, Object> props = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers,
                ConsumerConfig.GROUP_ID_CONFIG, "alert-router",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest",
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 200,
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        ReceiverOptions<String, String> options = ReceiverOptions.<String, String>create(props)
                .subscription(List.of(topic))
                .commitInterval(Duration.ofSeconds(1));

        subscription = KafkaReceiver.create(options).receive()
                .limitRate(256)
                .doOnNext(this::handle)
                .doOnNext(r -> r.receiverOffset().acknowledge())
                .retryWhen(Retry.backoff(Long.MAX_VALUE, Duration.ofSeconds(2)).maxBackoff(Duration.ofSeconds(30))
                        .doBeforeRetry(s -> log.warn("Kafka receive failed, retrying: {}", s.failure().getMessage())))
                .subscribe();
        log.info("alert-router consuming {} from {} (min score {})", topic, brokers, minScore);
    }

    @PreDestroy
    public void stop() {
        if (subscription != null) subscription.dispose();
    }

    private void handle(ReceiverRecord<String, String> record) {
        try {
            JsonNode evt = mapper.readTree(record.value());
            JsonNode pred = evt.path("prediction");
            String category = pred.path("label").asText("none");
            double score = pred.path("event_score").asDouble();
            metrics.counter("pulsewatch_scored_events", "category", category).increment();
            if ("none".equals(category) || score < minScore) return;

            Alert a = new Alert();
            a.id = evt.path("id").asText();
            a.text = evt.path("text").asText();
            a.city = evt.path("city").asText("unknown");
            a.source = evt.path("source").asText();
            a.lat = evt.path("lat").asDouble();
            a.lon = evt.path("lon").asDouble();
            a.category = category;
            a.confidence = pred.path("confidence").asDouble();
            a.eventScore = score;
            a.modelsAgree = pred.path("agreement").asBoolean();
            a.ingestedAt = evt.path("ingested_at").asLong();
            a.routedAt = System.currentTimeMillis();

            Incident inc = attachToIncident(a);
            a.incidentId = inc.id;
            a.incidentSize = inc.count;
            a.severity = severity(a, inc);
            a.channel = route(a);
            inc.severity = maxSeverity(inc.severity, a.severity);

            if (a.ingestedAt > 0) e2eTimer.record(a.routedAt - a.ingestedAt, TimeUnit.MILLISECONDS);
            metrics.counter("pulsewatch_alerts", "category", category, "severity", a.severity).increment();
            recent.addFirst(a);
            while (recent.size() > RECENT_LIMIT) recent.pollLast();
            alertSink.tryEmitNext(a);
        } catch (Exception e) {
            metrics.counter("pulsewatch_router_errors").increment();
            log.warn("skipping malformed record at offset {}: {}", record.offset(), e.getMessage());
        }
    }

    private Incident attachToIncident(Alert a) {
        long cutoff = a.routedAt - TimeUnit.MINUTES.toMillis(windowMinutes);
        incidents.values().removeIf(i -> i.lastSeen < cutoff);
        String key = a.category + "|" + a.city;
        return incidents.compute(key, (k, inc) -> {
            if (inc == null) {
                inc = new Incident();
                inc.id = "inc-" + UUID.randomUUID().toString().substring(0, 8);
                inc.category = a.category;
                inc.city = a.city;
                inc.lat = a.lat;
                inc.lon = a.lon;
                inc.firstSeen = a.routedAt;
                inc.severity = "low";
            }
            inc.count++;
            inc.lastSeen = a.routedAt;
            inc.maxScore = Math.max(inc.maxScore, a.eventScore);
            return inc;
        });
    }

    /** Severity blends model score, category impact, model agreement and corroboration volume. */
    static String severity(Alert a, Incident inc) {
        double s = a.eventScore * CATEGORY_WEIGHT.getOrDefault(a.category, 0.5);
        if (a.modelsAgree) s += 0.05;
        s += Math.min(0.25, Math.log10(inc.count) * 0.15);
        if (s >= 0.95) return "critical";
        if (s >= 0.8) return "high";
        if (s >= 0.6) return "medium";
        return "low";
    }

    static String route(Alert a) {
        switch (a.severity) {
            case "critical": return "pager+dashboard";
            case "high": return "email+dashboard";
            default: return "dashboard";
        }
    }

    private static final List<String> LEVELS = List.of("low", "medium", "high", "critical");

    private static String maxSeverity(String x, String y) {
        return LEVELS.indexOf(x) >= LEVELS.indexOf(y) ? x : y;
    }

    public Flux<Alert> stream() {
        return alertSink.asFlux().onBackpressureLatest();
    }

    public List<Alert> recent() {
        return new ArrayList<>(recent);
    }

    public List<Incident> incidents() {
        List<Incident> list = new ArrayList<>(incidents.values());
        list.sort(Comparator.comparingInt((Incident i) -> LEVELS.indexOf(i.severity)).thenComparingInt(i -> i.count).reversed());
        return list;
    }
}
