package io.pulsewatch.router;

/** An event that passed the routing threshold, enriched with severity and incident linkage. */
public class Alert {
    public String id;
    public String text;
    public String city;
    public String source;
    public double lat;
    public double lon;
    public String category;
    public double confidence;
    public double eventScore;
    public boolean modelsAgree;
    public String severity;
    public String channel;
    public String incidentId;
    public int incidentSize;
    public long ingestedAt;
    public long routedAt;
}
