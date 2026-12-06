package com.platform.detection.rules;

import com.fasterxml.jackson.databind.JsonNode;
import com.platform.detection.json.DetectionJson;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs the labelled evaluation dataset through the deterministic rules and
 * reports per-rule precision, recall, and the confusion counts.
 *
 * <p>Exact agreement is required: any mismatch is a regression. The dataset is
 * deliberately small and hand-labelled, so a perfect score is not a quality
 * claim about detection in production.</p>
 */
class AnomalyRulesEvaluationTest {

    private static final int MAX_CASES = 100;

    @Test
    void labelledDatasetMatchesTheRulesExactly() throws Exception {
        JsonNode dataset;
        try (InputStream input = getClass().getResourceAsStream(
                "/evaluation/error-rule-dataset.json")) {
            assertThat(input).as("dataset resource").isNotNull();
            dataset = DetectionJson.mapper().readTree(input);
        }

        assertThat(dataset.path("schema_version").asInt()).isEqualTo(1);
        double windowMinutes = dataset.path("window_minutes").asDouble();
        double ratioThreshold = dataset.path("error_ratio_threshold").asDouble();
        double rateThreshold = dataset.path("errors_per_minute_threshold").asDouble();
        assertThat(windowMinutes).isBetween(0.1, 60.0);
        assertThat(ratioThreshold).isBetween(0.0, 1.0);
        assertThat(rateThreshold).isBetween(0.0, 10_000.0);

        JsonNode cases = dataset.path("cases");
        assertThat(cases.isArray()).isTrue();
        assertThat(cases.size()).isBetween(1, MAX_CASES);

        Set<String> known = new HashSet<>();
        for (AnomalyRule rule : AnomalyRule.values()) {
            known.add(rule.name());
        }
        Set<String> ids = new HashSet<>();
        Map<String, long[]> counts = new LinkedHashMap<>();
        for (String name : known) {
            counts.put(name, new long[3]); // true positive, false positive, false negative
        }
        int mismatches = 0;
        for (JsonNode testCase : cases) {
            String id = testCase.path("id").asText();
            assertThat(ids.add(id)).as("duplicate case id %s", id).isTrue();
            long total = testCase.path("total").asLong();
            long errors = testCase.path("errors").asLong();
            assertThat(total).isBetween(0L, 10_000_000L);
            // errors may exceed total only in the explicit no-traffic case,
            // which the rules must ignore.
            assertThat(errors).isBetween(0L, 10_000_000L);
            Set<String> expected = new HashSet<>();
            testCase.path("expected").forEach(node -> expected.add(node.asText()));
            assertThat(known).as("case %s labels known rules", id).containsAll(expected);

            Set<String> actual = new HashSet<>();
            AnomalyRules.evaluate(total, errors, windowMinutes, ratioThreshold, rateThreshold)
                    .forEach(rule -> actual.add(rule.name()));
            if (!actual.equals(expected)) {
                mismatches++;
            }
            for (String rule : known) {
                long[] count = counts.get(rule);
                boolean want = expected.contains(rule);
                boolean got = actual.contains(rule);
                if (want && got) {
                    count[0]++;
                } else if (!want && got) {
                    count[1]++;
                } else if (want && !got) {
                    count[2]++;
                }
            }
        }
        assertThat(mismatches).as("cases with a label mismatch").isZero();
        long truePositives = 0;
        long falsePositives = 0;
        long falseNegatives = 0;
        for (Map.Entry<String, long[]> entry : counts.entrySet()) {
            long[] count = entry.getValue();
            double precision = count[0] + count[1] == 0
                    ? 1.0
                    : (double) count[0] / (count[0] + count[1]);
            double recall = count[0] + count[2] == 0
                    ? 1.0
                    : (double) count[0] / (count[0] + count[2]);
            assertThat(precision).as("%s precision", entry.getKey()).isEqualTo(1.0);
            assertThat(recall).as("%s recall", entry.getKey()).isEqualTo(1.0);
            truePositives += count[0];
            falsePositives += count[1];
            falseNegatives += count[2];
        }
        System.out.printf(
                "evaluation: cases=%d tp=%d fp=%d fn=%d%n",
                cases.size(), truePositives, falsePositives, falseNegatives);
    }

    @Test
    void datasetIsBoundedAndHasNoDuplicateIdentifiers() throws Exception {
        JsonNode dataset;
        try (InputStream input = getClass().getResourceAsStream(
                "/evaluation/error-rule-dataset.json")) {
            dataset = DetectionJson.mapper().readTree(input);
        }
        List<String> ids = new java.util.ArrayList<>();
        dataset.path("cases").forEach(node -> ids.add(node.path("id").asText()));
        assertThat(ids).hasSizeLessThanOrEqualTo(MAX_CASES);
        assertThat(new HashSet<>(ids)).hasSameSizeAs(ids);
        assertThat(ids).allMatch(id -> id.matches("[a-z0-9-]{1,64}"));
    }
}
