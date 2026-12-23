package io.pulsewatch.router;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SeverityTest {
    private static Alert alert(String category, double score, boolean agree) {
        Alert a = new Alert();
        a.category = category;
        a.eventScore = score;
        a.modelsAgree = agree;
        return a;
    }

    private static Incident incident(int count) {
        Incident i = new Incident();
        i.count = count;
        return i;
    }

    @Test
    void corroboratedViolenceIsCritical() {
        Alert a = alert("violence", 0.97, true);
        a.severity = AlertRouter.severity(a, incident(20));
        assertEquals("critical", a.severity);
        assertEquals("pager+dashboard", AlertRouter.route(a));
    }

    @Test
    void singleLowConfidenceOutageIsLow() {
        assertEquals("low", AlertRouter.severity(alert("outage", 0.62, false), incident(1)));
    }
}
