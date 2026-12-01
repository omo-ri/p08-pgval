package p08.http;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;

/** A single-use test barrier on the measured operator, shared only with this run. */
final class StageGate {
    private static final Path DIR = Path.of("/pgval-gate");
    private static boolean initialized;
    private static JsonNode config;

    static void beforeEmit(long start, int subtask, int attempt, ObjectNode row) throws Exception {
        if (!initialized) {
            Path file = DIR.resolve("config.json");
            if (Files.isRegularFile(file)) {
                config = HttpJob.JSON.readTree(Files.readAllBytes(file));
                if (!config.required("run_id").asText().equals(System.getenv("PGVAL_RUN_ID"))
                        || !config.required("name").asText().equals("before_minute_emit")) {
                    throw new IllegalStateException("Stage gate configuration does not match this run");
                }
            }
            initialized = true;
        }
        if (config == null || start != config.required("window_start").longValue()) {
            return;
        }
        boolean replay = Files.exists(DIR.resolve("release"));
        ObjectNode info = config.deepCopy();
        info.put("attempt", attempt).put("subtask", subtask).put("unix_ms", System.currentTimeMillis());
        info.set("minute_stats", row);
        Path tmp = Files.createTempFile(DIR, "barrier-", ".tmp");
        Files.write(tmp, HttpJob.JSON.writeValueAsBytes(info));
        if (Files.getFileStore(tmp).supportsFileAttributeView("posix")) {
            Files.setPosixFilePermissions(tmp, PosixFilePermissions.fromString("rw-r--r--"));
        }
        Files.move(tmp, DIR.resolve(replay ? "replay.json" : "signal.json"), StandardCopyOption.ATOMIC_MOVE);
        if (!replay) {
            // Only a new task attempt may emit this minute. An unreached fault fails the run.
            while (!Files.exists(DIR.resolve("release"))) {
                Thread.sleep(50);
            }
            throw new IllegalStateException("Old attempt survived the stage-bound restart");
        }
    }
}
