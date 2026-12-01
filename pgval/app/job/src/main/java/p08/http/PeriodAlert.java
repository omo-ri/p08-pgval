package p08.http;

import com.fasterxml.jackson.databind.JsonNode;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;

/** Interpret the plan's condition on the actual minute records. */
final class PeriodAlert {
    private final Predicate<JsonNode> acceptsMinute;
    private final BigInteger warn;
    private final BigInteger critical;

    PeriodAlert(JsonNode config) {
        acceptsMinute = compile(config.required("condition"));
        warn = config.required("m").bigIntegerValue();
        critical = config.required("n").bigIntegerValue();
    }

    boolean fails(JsonNode minute) {
        return !acceptsMinute.test(minute);
    }

    String level(int failedMinutes) {
        BigInteger count = BigInteger.valueOf(failedMinutes);
        if (count.compareTo(critical) >= 0) {
            return "crit";
        }
        return count.compareTo(warn) >= 0 ? "warn" : "ok";
    }

    private static BigDecimal number(JsonNode node) {
        return node.isIntegralNumber() ? new BigDecimal(node.bigIntegerValue()) : new BigDecimal(node.doubleValue());
    }

    private static BigDecimal metric(JsonNode minute, String name) {
        if (name.equals("request_count")) {
            return BigDecimal.valueOf(minute.required("request_ids").size());
        }
        if (!name.startsWith("status_counts.")) {
            return number(minute.required(name));
        }
        String code = name.substring("status_counts.".length());
        JsonNode counts = minute.required("status_counts");
        if (!code.endsWith("xx")) {
            return BigDecimal.valueOf(counts.path(code).asLong());
        }
        int lower = (code.charAt(0) - '0') * 100;
        int total = 0;
        for (int status = lower; status < lower + 100; status++) {
            total += counts.path(Integer.toString(status)).asInt();
        }
        return BigDecimal.valueOf(total);
    }

    private static Predicate<JsonNode> compile(JsonNode rule) {
        if (rule.has("all") || rule.has("any")) {
            boolean all = rule.has("all");
            List<Predicate<JsonNode>> children = new ArrayList<>();
            rule.required(all ? "all" : "any").forEach(child -> children.add(compile(child)));
            return minute -> all ? children.stream().allMatch(test -> test.test(minute))
                                 : children.stream().anyMatch(test -> test.test(minute));
        }
        String field = rule.required("metric").asText();
        BigDecimal value = number(rule.required("value"));
        String op = rule.required("op").asText();
        return minute -> {
            int order = metric(minute, field).compareTo(value);
            switch (op) {
                case "<": return order < 0;
                case "<=": return order <= 0;
                case "==": return order == 0;
                case "!=": return order != 0;
                case ">=": return order >= 0;
                case ">": return order > 0;
                default: throw new IllegalArgumentException("Invalid alert operator: " + op);
            }
        };
    }
}
