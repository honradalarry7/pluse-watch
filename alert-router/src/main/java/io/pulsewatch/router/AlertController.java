package io.pulsewatch.router;

import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;

import java.time.Duration;
import java.util.List;

@RestController
@RequestMapping("/api")
@CrossOrigin(origins = "*")
public class AlertController {
    private final AlertRouter router;

    public AlertController(AlertRouter router) {
        this.router = router;
    }

    @GetMapping("/alerts")
    public List<Alert> recent() {
        return router.recent();
    }

    @GetMapping("/incidents")
    public List<Incident> incidents() {
        return router.incidents();
    }

    /** Live alert feed via Server-Sent Events, with heartbeats to keep proxies from closing idle streams. */
    @GetMapping(path = "/alerts/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<Alert>> stream() {
        Flux<ServerSentEvent<Alert>> alerts = router.stream()
                .map(a -> ServerSentEvent.builder(a).event("alert").id(a.id).build());
        Flux<ServerSentEvent<Alert>> heartbeat = Flux.interval(Duration.ofSeconds(15))
                .map(i -> ServerSentEvent.<Alert>builder().comment("keepalive").build());
        return Flux.merge(alerts, heartbeat);
    }
}
