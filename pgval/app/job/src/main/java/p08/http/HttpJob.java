package p08.http;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessAllWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.producer.ProducerConfig;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.MathContext;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;

/** One instance per stage, with a committed Kafka hand-off between independent jobs. */
public class HttpJob {
    static final ObjectMapper JSON = new ObjectMapper();

    private static double average(BigInteger sum, long count) {
        // Avoid rounding a large integral sum to double before division.
        return new BigDecimal(sum).divide(BigDecimal.valueOf(count), new MathContext(40)).doubleValue();
    }

    private static long timestamp(String raw, boolean minute) {
        try {
            JsonNode row = JSON.readTree(raw);
            if (minute) {
                return LocalDateTime.parse(row.required("timestamp").asText()).toInstant(ZoneOffset.UTC).toEpochMilli();
            }
            return row.required("window_start").longValue();
        } catch (IOException e) {
            throw new IllegalArgumentException("Invalid Kafka JSON", e);
        }
    }

    public static void main(String[] args) throws Exception {
        ParameterTool options = ParameterTool.fromArgs(args);
        String stage = options.getRequired("stage");
        boolean minute = stage.equals("minute");
        if (!minute && !stage.equals("period")) {
            throw new IllegalArgumentException("Unknown stage " + stage);
        }
        String pg = options.get("pg", "e1");
        if (!pg.equals("e1") && !pg.equals("a1")) {
            throw new IllegalArgumentException("Unknown guarantee " + pg);
        }
        String input = minute ? "request" : "minute_stats";
        String output = minute ? "minute_stats" : "period_status";
        String kafka = options.get("kafka", "kafka:9092");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.disableOperatorChaining();
        env.enableCheckpointing(5000, CheckpointingMode.EXACTLY_ONCE);
        KafkaSource<String> source = KafkaSource.<String>builder()
            .setBootstrapServers(kafka).setTopics(input).setGroupId("p08-http-" + stage)
            .setStartingOffsets(OffsetsInitializer.earliest()).setProperty("isolation.level", "read_committed")
            .setValueOnlyDeserializer(new SimpleStringSchema()).build();
        WatermarkStrategy<String> wm = WatermarkStrategy.<String>forMonotonousTimestamps()
            .withTimestampAssigner((value, kafkaTime) -> timestamp(value, minute));
        DataStream<String> rows = env.fromSource(source, wm, input + "-source");
        DataStream<String> aggregated;
        if (minute) {
            aggregated = rows.windowAll(TumblingEventTimeWindows.of(Time.minutes(1)))
                    .process(new Minute()).name("http-minute-window").uid("http-minute-window");
        } else {
            aggregated = rows.windowAll(TumblingEventTimeWindows.of(Time.minutes(10)))
                    .process(new Period(Files.readString(Path.of(options.getRequired("alert-file")))))
                    .name("http-period-window").uid("http-period-window");
        }
        Properties producer = new Properties();
        producer.setProperty(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, "60000");
        KafkaSink<String> sink = KafkaSink.<String>builder().setBootstrapServers(kafka)
            .setKafkaProducerConfig(producer).setTransactionalIdPrefix("p08-http-" + stage + "-")
            .setDeliveryGuarantee(pg.equals("e1") ? DeliveryGuarantee.EXACTLY_ONCE : DeliveryGuarantee.AT_LEAST_ONCE)
            .setRecordSerializer(KafkaRecordSerializationSchema.builder().setTopic(output)
                .setValueSerializationSchema(new SimpleStringSchema()).build()).build();
        aggregated.sinkTo(sink).name(output + "-sink").uid(output + "-sink");
        env.execute("PGVal HTTP " + stage + " " + pg);
    }

    static class Minute extends ProcessAllWindowFunction<String, String, TimeWindow> {
        @Override
        public void process(Context context, Iterable<String> input, Collector<String> output) throws Exception {
            Map<BigInteger, Integer> counts = new TreeMap<>();
            List<BigInteger> ids = new ArrayList<>();
            List<BigInteger> times = new ArrayList<>();
            BigInteger sum = BigInteger.ZERO;
            for (String value : input) {
                JsonNode request = JSON.readTree(value);
                ids.add(request.required("id").bigIntegerValue());
                counts.merge(request.required("error_code").bigIntegerValue(), 1, Integer::sum);
                BigInteger elapsed = request.required("response_time").bigIntegerValue();
                times.add(elapsed);
                sum = sum.add(elapsed);
            }
            Collections.sort(times);
            Collections.sort(ids);
            int n = times.size();
            long start = context.window().getStart();
            ObjectNode row = JSON.createObjectNode().put("window_start", start)
                    .put("response_time_sum", sum).put("avg_response_time", average(sum, n))
                    .put("p95_response_time", times.get((int) ((95L*n + 99)/100) - 1))
                    .put("p99_response_time", times.get((int) ((99L*n + 99)/100) - 1));
            row.set("status_counts", JSON.valueToTree(counts));
            row.set("request_ids", JSON.valueToTree(ids));
            StageGate.beforeEmit(start, getRuntimeContext().getIndexOfThisSubtask(),
                                 getRuntimeContext().getAttemptNumber(), row);
            output.collect(row.toString());
        }
    }

    static class Period extends ProcessAllWindowFunction<String, String, TimeWindow> {
        private final String alertConfig;
        private transient PeriodAlert alert;

        Period(String alertConfig) {
            this.alertConfig = alertConfig;
        }

        @Override
        public void open(Configuration parameters) throws IOException {
            alert = new PeriodAlert(JSON.readTree(alertConfig));
        }

        @Override
        public void process(Context context, Iterable<String> input, Collector<String> output) throws Exception {
            int failed = 0;
            long requests = 0;
            BigInteger total = BigInteger.ZERO;
            BigInteger max = BigInteger.ZERO;
            List<Long> minutes = new ArrayList<>();
            for (String value : input) {
                JsonNode row = JSON.readTree(value);
                if (alert.fails(row)) {
                    failed++;
                }
                minutes.add(row.required("window_start").longValue());
                requests += row.required("request_ids").size();
                total = total.add(row.required("response_time_sum").bigIntegerValue());
                max = max.max(row.required("p99_response_time").bigIntegerValue());
            }
            Collections.sort(minutes);
            ObjectNode row = JSON.createObjectNode().put("window_start", context.window().getStart())
                    .put("failed_minute_count", failed).put("alert_level", alert.level(failed))
                    .put("avg_response_time", average(total, requests)).put("max_p99_response_time", max);
            row.set("minute_windows", JSON.valueToTree(minutes));
            output.collect(row.toString());
        }
    }
}
