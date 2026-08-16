package bo.edu.rendimiento;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.CheckpointingMode;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Properties;

public class AcademicAnalyticsJob {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);

        String kafka = params.get("kafka", getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"));
        String inputTopic = params.get("input-topic", getenv("KAFKA_TOPIC_EVENTS", "academic-events"));
        String resultsTopic = params.get("results-topic", getenv("KAFKA_TOPIC_RESULTS", "academic-results"));
        String alertsTopic = params.get("alerts-topic", getenv("KAFKA_TOPIC_ALERTS", "student-alerts"));
        String groupId = params.get("group-id", getenv("FLINK_GROUP_ID", "flink-academic-analytics"));
        double threshold = params.getDouble("risk-threshold",
                Double.parseDouble(getenv("RISK_THRESHOLD", "60")));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10000L, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(5000L);

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(kafka)
                .setTopics(inputTopic)
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> raw = env.fromSource(
                source,
                WatermarkStrategy.noWatermarks(),
                "Kafka Academic Events"
        );

        DataStream<AcademicEvent> events = raw
                .map(AcademicEvent::fromJson)
                .filter(e -> e.studentId != null && !e.studentId.isBlank())
                .name("Parse academic events");

        DataStream<AnalyticsResult> results = events
                .keyBy(e -> e.studentId)
                .process(new StudentAnalytics(threshold))
                .name("Real-time student analytics");

        DataStream<String> resultJson = results.map(AcademicAnalyticsJob::resultToJson);
        DataStream<String> alertJson = results
                .filter(r -> "ALTO".equals(r.riskLevel))
                .map(AcademicAnalyticsJob::alertToJson);

        KafkaSink<String> resultSink = kafkaSink(kafka, resultsTopic);
        KafkaSink<String> alertSink = kafkaSink(kafka, alertsTopic);

        resultJson.sinkTo(resultSink).name("Kafka academic-results");
        alertJson.sinkTo(alertSink).name("Kafka student-alerts");

        // Persistencia directa de métricas y alertas en PostgreSQL.
        results.addSink(new PostgresMetricsSink(
                getenv("POSTGRES_HOST", "postgres"),
                getenv("POSTGRES_PORT", "5432"),
                getenv("POSTGRES_DB", "rendimiento_academico"),
                getenv("POSTGRES_USER", "postgres"),
                getenv("POSTGRES_PASSWORD", "postgres")
        )).name("PostgreSQL student metrics");

        env.execute("Analitica de desempeno academico en tiempo real");
    }

    private static KafkaSink<String> kafkaSink(String bootstrap, String topic) {
        return KafkaSink.<String>builder()
                .setBootstrapServers(bootstrap)
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(topic)
                                .setValueSerializationSchema(new SimpleStringSchema())
                                .build()
                )
                .build();
    }

    private static String resultToJson(AnalyticsResult r) {
        try {
            return MAPPER.writeValueAsString(r);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static String alertToJson(AnalyticsResult r) {
        try {
            return MAPPER.writeValueAsString(new Alert(
                    r.studentId,
                    "ACADEMIC_RISK",
                    "Promedio acumulado por debajo del umbral: " + r.averageScore,
                    Instant.now().toString()
            ));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static String getenv(String key, String fallback) {
        String value = System.getenv(key);
        return value == null || value.isBlank() ? fallback : value;
    }

    public static class AcademicEvent {
        public String eventId;
        public String timestamp;
        public String studentId;
        public String courseId;
        public String eventType;
        public Double score;
        public Integer durationSeconds;

        public static AcademicEvent fromJson(String json) {
            try {
                JsonNode n = MAPPER.readTree(json);
                AcademicEvent e = new AcademicEvent();
                e.eventId = text(n, "event_id");
                e.timestamp = text(n, "timestamp");
                e.studentId = text(n, "student_id");
                e.courseId = text(n, "course_id");
                e.eventType = text(n, "event_type");
                e.score = n.hasNonNull("score") ? n.get("score").asDouble() : null;
                e.durationSeconds = n.hasNonNull("duration_seconds")
                        ? n.get("duration_seconds").asInt() : 0;
                return e;
            } catch (Exception ex) {
                throw new IllegalArgumentException("Evento JSON inválido: " + json, ex);
            }
        }

        private static String text(JsonNode n, String field) {
            return n.hasNonNull(field) ? n.get(field).asText() : null;
        }
    }

    public static class StudentState {
        public long events;
        public long participation;
        public long durationSeconds;
        public double scoreSum;
        public long scoreCount;
        public String lastEventAt;
    }

    public static class AnalyticsResult {
        public String studentId;
        public long eventsCount;
        public long participationCount;
        public long totalDurationSeconds;
        public double averageScore;
        public String riskLevel;
        public String lastEventAt;

        public AnalyticsResult() {}

        public AnalyticsResult(String studentId, StudentState s, double threshold) {
            this.studentId = studentId;
            this.eventsCount = s.events;
            this.participationCount = s.participation;
            this.totalDurationSeconds = s.durationSeconds;
            this.averageScore = s.scoreCount == 0 ? 0.0 : round(s.scoreSum / s.scoreCount);
            this.riskLevel = (s.scoreCount > 0 && this.averageScore < threshold) ? "ALTO" : "NORMAL";
            this.lastEventAt = s.lastEventAt;
        }

        private static double round(double value) {
            return Math.round(value * 100.0) / 100.0;
        }
    }

    public static class Alert {
        public String student_id;
        public String alert_type;
        public String message;
        public String created_at;

        public Alert(String studentId, String type, String message, String createdAt) {
            this.student_id = studentId;
            this.alert_type = type;
            this.message = message;
            this.created_at = createdAt;
        }
    }

    public static class StudentAnalytics
            extends KeyedProcessFunction<String, AcademicEvent, AnalyticsResult> {

        private final double threshold;
        private transient ValueState<StudentState> state;

        public StudentAnalytics(double threshold) {
            this.threshold = threshold;
        }

        @Override
        public void open(Configuration parameters) {
            ValueStateDescriptor<StudentState> descriptor =
                    new ValueStateDescriptor<>(
                            "student-state",
                            Types.POJO(StudentState.class)
                    );
            state = getRuntimeContext().getState(descriptor);
        }

        @Override
        public void processElement(
                AcademicEvent event,
                Context context,
                Collector<AnalyticsResult> out) throws Exception {

            StudentState s = state.value();
            if (s == null) {
                s = new StudentState();
            }

            s.events++;
            s.durationSeconds += event.durationSeconds == null ? 0 : event.durationSeconds;

            if ("participation".equalsIgnoreCase(event.eventType)) {
                s.participation++;
            }

            if (event.score != null) {
                s.scoreSum += event.score;
                s.scoreCount++;
            }

            s.lastEventAt = event.timestamp;
            state.update(s);

            out.collect(new AnalyticsResult(event.studentId, s, threshold));
        }
    }

    public static class PostgresMetricsSink
            extends org.apache.flink.streaming.api.functions.sink.RichSinkFunction<AnalyticsResult> {

        private final String host;
        private final String port;
        private final String db;
        private final String user;
        private final String password;

        private transient Connection connection;
        private transient PreparedStatement statement;

        public PostgresMetricsSink(String host, String port, String db,
                                   String user, String password) {
            this.host = host;
            this.port = port;
            this.db = db;
            this.user = user;
            this.password = password;
        }

        @Override
        public void open(Configuration parameters) throws Exception {
            connection = DriverManager.getConnection(
                    "jdbc:postgresql://" + host + ":" + port + "/" + db,
                    user,
                    password
            );

            statement = connection.prepareStatement("""
                INSERT INTO student_metrics
                (student_id, events_count, average_score,
                 participation_count, total_duration_seconds,
                 last_event_at, risk_level, updated_at)
                VALUES (?, ?, ?, ?, ?, ?::timestamptz, ?, NOW())
                ON CONFLICT (student_id) DO UPDATE SET
                    events_count = EXCLUDED.events_count,
                    average_score = EXCLUDED.average_score,
                    participation_count = EXCLUDED.participation_count,
                    total_duration_seconds = EXCLUDED.total_duration_seconds,
                    last_event_at = EXCLUDED.last_event_at,
                    risk_level = EXCLUDED.risk_level,
                    updated_at = NOW()
            """);
        }

        @Override
        public void invoke(AnalyticsResult r, Context context) throws Exception {
            statement.setString(1, r.studentId);
            statement.setLong(2, r.eventsCount);
            statement.setDouble(3, r.averageScore);
            statement.setLong(4, r.participationCount);
            statement.setLong(5, r.totalDurationSeconds);
            statement.setString(6, r.lastEventAt);
            statement.setString(7, r.riskLevel);
            statement.executeUpdate();

            if (connection.getAutoCommit()) {
                return;
            }
            connection.commit();
        }

        @Override
        public void close() throws Exception {
            if (statement != null) statement.close();
            if (connection != null) connection.close();
        }
    }
}
