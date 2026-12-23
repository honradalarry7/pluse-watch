package io.pulsewatch.router;

/** Groups alerts of the same category in the same city within a sliding time window. */
public class Incident {
    public String id;
    public String category;
    public String city;
    public double lat;
    public double lon;
    public int count;
    public double maxScore;
    public String severity;
    public long firstSeen;
    public long lastSeen;
}
