package org.sagebionetworks.bridge.addf.transform;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;
import java.util.zip.ZipOutputStream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import org.sagebionetworks.bridge.addf.decrypt.DecryptedArchive;
import org.sagebionetworks.bridge.addf.publish.ParquetTableReader;
import org.sagebionetworks.bridge.addf.transform.activity.EveningLogBuilder;
import org.sagebionetworks.bridge.addf.transform.activity.KeyboardSessionsBuilder;
import org.sagebionetworks.bridge.addf.transform.activity.Phq9Builder;
import org.sagebionetworks.bridge.addf.transform.activity.SelfRatingBuilder;
import org.sagebionetworks.bridge.addf.transform.activity.TrailMakingBuilder;
import org.sagebionetworks.bridge.rest.model.HealthDataRecordEx3;

/**
 * ADDF §7 — the <b>golden-file test</b>, on synthetic data. Each case is a hand-built upload archive (zipped exactly as
 * an upload arrives) and a hand-computed expected row. The archive is unzipped, routed by {@link RecordFlattener},
 * flattened, written through {@link ParquetRowWriter} and read back through {@link ParquetTableReader}; the delivered
 * row must match the expected one column for column.
 *
 * <p>No real or de-identified participant data is used: every payload below is invented, and every expected value is
 * worked out by hand from it (not produced by the code under test), so a change in parsing, scoring, summarising, time
 * handling or Parquet encoding shows up as a mismatch.</p>
 *
 * <p><b>Logical, never byte.</b> Values are compared through {@link ParquetTableReader} by column type: integers as
 * longs, decimals within {@link #EPSILON}, JSON columns as parsed trees.</p>
 *
 * <p><b>What is and isn't asserted.</b> Every column is checked except the ones sourced from the Bridge record rather
 * than from the archive ({@link #RECORD_SOURCED_COLUMNS}); those are covered by the per-builder and
 * {@code FileRecordBuilder} tests. {@code go_no_go} is covered by {@code GoNoGoBuilderTest}; {@code demographics} is
 * merged at publish and covered by {@code SnapshotDeltaBuilderTest}.</p>
 */
public class GoldenFlattenerTest {
    /** Columns that come from the {@code HealthDataRecordEx3} / consent gate, not from the archive. */
    private static final Set<String> RECORD_SOURCED_COLUMNS = ImmutableSet.of(
            "record_id", "health_code", "participant_version", "app_version", "platform", "device_name",
            "uploaded_on", "is_test");

    /** Decimal columns are compared with a tolerance; everything else must be exactly equal. */
    private static final double EPSILON = 1e-6;

    private static final String HEALTH_CODE = "synthetic-health-code";
    private static final Integer PARTICIPANT_VERSION = 2;
    private static final String UPLOADED_ON = "2026-03-06T12:00:00.000Z";
    private static final String CLIENT_INFO = "biaffect-3/68 (iPhone 11 Pro; iOS/26.5.2)";

    private RecordFlattener flattener;
    private ParquetRowWriter parquetRowWriter;
    private ParquetTableReader parquetTableReader;
    private File tempDir;

    @BeforeClass
    public void before() throws Exception {
        SummaryComputer summaryComputer = new SummaryComputer();
        KeyboardSessionsBuilder keyboard = new KeyboardSessionsBuilder();
        keyboard.setSummaryComputer(summaryComputer);

        flattener = new RecordFlattener();
        flattener.setActivityRowBuilders(ImmutableList.<ActivityRowBuilder>of(
                new Phq9Builder(), new SelfRatingBuilder(), new EveningLogBuilder(), new TrailMakingBuilder(),
                keyboard));
        flattener.setDemographicsBuilder(new DemographicsBuilder());

        parquetRowWriter = new ParquetRowWriter();
        parquetTableReader = new ParquetTableReader();
        tempDir = Files.createTempDirectory("addf-golden").toFile();
    }

    @AfterClass
    public void after() {
        deleteRecursively(tempDir);
    }

    // -----------------------------------------------------------------------------------------------------------
    // Synthetic fixtures: archive members in, expected archive-sourced columns out
    // -----------------------------------------------------------------------------------------------------------

    @DataProvider(name = "fixtures")
    public Object[][] fixtures() {
        return new Object[][] {
                // PHQ-9: frequency labels map 0-3, difficulty has its own 0-3 scale and is not summed.
                // total_score = 1 + 2 + 3 + 0 + 1 + 0 + 1 + 0 = 8.
                { "rec-SYN-phq9", AddfTables.PHQ9,
                        ImmutableMap.of(
                                "info.json", "{\"item\":\"PHQ-9\",\"createdOn\":\"2026-03-02T09:15:00.000-05:00\"}",
                                "answers.json", "{\"anhedonia\":\"Several days\","
                                        + "\"depression\":\"More than half the days\","
                                        + "\"sleep\":\"Nearly every day\",\"energy\":\"Not at all\","
                                        + "\"appetite\":\"Several days\",\"discouragement\":\"Not at all\","
                                        + "\"concentration\":\"Several days\",\"speed\":\"Not at all\","
                                        + "\"difficulty\":\"Somewhat difficult\"}"),
                        expected(
                                "created_on", "2026-03-02T14:15:00.000Z",
                                "time_zone", "-05:00",
                                "anhedonia", 1L, "depression", 2L, "sleep", 3L, "energy", 0L, "appetite", 1L,
                                "discouragement", 0L, "concentration", 1L, "speed", 0L, "difficulty", 1L,
                                "total_score", 8L) },

                // The "daily" assessment flattens into self_rating; ratings pass straight through.
                { "rec-SYN-daily", AddfTables.SELF_RATING,
                        ImmutableMap.of(
                                "info.json", "{\"item\":\"daily\",\"createdOn\":\"2026-03-02T20:45:30.250+01:00\"}",
                                "answers.json",
                                "{\"energy\":3,\"mood\":4,\"thoughts\":2,\"impulsiveness\":1,\"attention\":5}"),
                        expected(
                                "created_on", "2026-03-02T19:45:30.250Z",
                                "time_zone", "+01:00",
                                "energy", 3L, "mood", 4L, "thoughts", 2L, "impulsiveness", 1L, "attention", 5L) },

                // Evening log, with a half-hour offset to pin offset recovery.
                { "rec-SYN-evening", AddfTables.EVENING_LOG,
                        ImmutableMap.of(
                                "info.json",
                                "{\"item\":\"Evening_Log\",\"createdOn\":\"2026-03-03T21:00:00.000+05:30\"}",
                                "answers.json", "{\"mood\":2,\"fatigue\":3,\"fidgeting\":1,\"energy\":4,"
                                        + "\"speech\":2,\"irritability\":5}"),
                        expected(
                                "created_on", "2026-03-03T15:30:00.000Z",
                                "time_zone", "+05:30",
                                "mood", 2L, "fatigue", 3L, "fidgeting", 1L, "energy", 4L, "speech", 2L,
                                "irritability", 5L) },

                // Trail making: created_on/time_zone come from trailmaking.json startDate; taps/points verbatim.
                { "rec-SYN-trail", AddfTables.TRAIL_MAKING,
                        ImmutableMap.of(
                                "info.json", "{\"item\":\"Trail_Making\"}",
                                "trailmaking.json", "{\"numberOfErrors\":3,\"runtime\":18.25,\"pauseInterval\":0.75,"
                                        + "\"startDate\":\"2026-03-04T08:00:00.000-07:00\","
                                        + "\"taps\":[{\"index\":0,\"timestamp\":1.5,\"incorrect\":false},"
                                        + "{\"index\":1,\"timestamp\":2.75,\"incorrect\":true}],"
                                        + "\"points\":[{\"x\":10,\"y\":20},{\"x\":30,\"y\":40}]}"),
                        expected(
                                "created_on", "2026-03-04T15:00:00.000Z",
                                "time_zone", "-07:00",
                                "number_of_errors", 3L,
                                "runtime_sec", 18.25,
                                "pause_interval_sec", 0.75,
                                "taps", "[{\"index\":0,\"timestamp\":1.5,\"incorrect\":false},"
                                        + "{\"index\":1,\"timestamp\":2.75,\"incorrect\":true}]",
                                "points", "[{\"x\":10,\"y\":20},{\"x\":30,\"y\":40}]") },

                // Keyboard session: session-level timestamp/duration win over keylog-derived values; time_zone comes
                // from info.json. Holds 0.1, 0.2, 0.3, 0.6, 0.15 -> mean 0.27, median 0.2. Distances 2, 4 -> mean 3.
                // Motion magnitudes 1, 2, 6 -> count 3, mean 3, max 6. 1772701200.25 = 2026-03-05T09:00:00.250Z.
                { "rec-SYN-keyboard", AddfTables.KEYBOARD_SESSIONS,
                        ImmutableMap.of(
                                "info.json",
                                "{\"item\":\"KeyboardSession\",\"createdOn\":\"2026-03-05T18:00:00.000+09:00\"}",
                                "Session.json", "{\"timestamp\":1772701200.25,\"duration\":4.5,\"keylogs\":"
                                        + KEYLOGS + "}",
                                "motion.json", "{\"items\":[{\"vectorMagnitude\":1.0},{\"vectorMagnitude\":2.0},"
                                        + "{\"vectorMagnitude\":6.0}]}"),
                        expected(
                                "session_start", "2026-03-05T09:00:00.250Z",
                                "time_zone", "+09:00",
                                "duration_sec", 4.5,
                                "total_keys", 5L, "n_alphabet", 2L, "n_numeral", 1L, "n_punctuation", 0L,
                                "n_symbol", 0L, "n_emoji", 0L, "n_backspace", 1L, "n_space", 1L,
                                "n_suggestion", 0L, "n_autocorrection", 0L, "n_other", 0L,
                                "mean_hold_duration", 0.27,
                                "median_hold_duration", 0.2,
                                "mean_dist_from_center", 3.0,
                                "motion_sample_count", 3L,
                                "accel_mag_mean", 3.0,
                                "accel_mag_max", 6.0,
                                "keylogs", KEYLOGS) },
        };
    }

    /** The synthetic keylogs array, delivered verbatim in the {@code keylogs} column. */
    private static final String KEYLOGS = "["
            + "{\"value\":\"alphabet\",\"duration\":0.1,\"timestamp\":1772701200.25,\"distanceFromCenter\":2.0},"
            + "{\"value\":\"alphabet\",\"duration\":0.2,\"timestamp\":1772701201.0,\"distanceFromCenter\":4.0},"
            + "{\"value\":\"backspace\",\"duration\":0.3,\"timestamp\":1772701202.0},"
            + "{\"value\":\"space\",\"duration\":0.6,\"timestamp\":1772701203.0},"
            + "{\"value\":\"numeral\",\"duration\":0.15,\"timestamp\":1772701204.0}]";

    @Test(dataProvider = "fixtures")
    public void flattenedRowMatchesTheGolden(String recordId, String table, Map<String, String> members,
            Map<String, Object> expected) throws Exception {
        DecryptedArchive archive = openArchive(recordId, members);
        String item = flattener.resolveItem(archive);
        assertNotNull(item, "could not resolve the assessment item for " + recordId);

        FlattenContext ctx = new FlattenContext(archive, ClientInfo.parse(CLIENT_INFO), PARTICIPANT_VERSION, false,
                UPLOADED_ON);
        TableRow built = flattener.flattenContent(ctx, item);
        assertNotNull(built, "no content row built for " + recordId + " (item=" + item + ")");
        assertEquals(built.getTable(), table);

        // Logical schema: the row carries exactly the contract's columns, no more and no fewer. Compared as a set —
        // a TableRow's insertion order is not the delivered column order (ParquetRowWriter emits in AddfTables order).
        assertEquals(new TreeSet<>(built.getValues().keySet()), new TreeSet<>(AddfTables.columnNames(table)),
                table + " row must carry exactly the contract's columns");

        // Round-trip through the real writer and reader, so the comparison is against what would be delivered.
        File parquet = new File(tempDir, recordId + ".parquet");
        parquetRowWriter.write(built, parquet);
        assertEquals(parquetTableReader.readColumnNames(parquet), AddfTables.columnNames(table),
                table + " delivered schema");
        List<TableRow> delivered = parquetTableReader.read(table, parquet);
        assertEquals(delivered.size(), 1);
        TableRow actual = delivered.get(0);

        List<String> mismatches = new ArrayList<>();
        for (Column column : AddfTables.columnsFor(table)) {
            String name = column.getName();
            if (RECORD_SOURCED_COLUMNS.contains(name)) {
                continue;
            }
            assertTrue(expected.containsKey(name), "fixture for " + recordId + " has no expectation for " + name);
            if (!valuesMatch(column, expected.get(name), actual.get(name))) {
                mismatches.add(name + ": expected=" + expected.get(name) + " actual=" + actual.get(name));
            }
        }
        assertTrue(mismatches.isEmpty(), table + " (" + recordId + ") differs from the golden: " + mismatches);
    }

    // -----------------------------------------------------------------------------------------------------------
    // Fixture plumbing
    // -----------------------------------------------------------------------------------------------------------

    private static Map<String, Object> expected(Object... keyValues) {
        Map<String, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            map.put((String) keyValues[i], keyValues[i + 1]);
        }
        return map;
    }

    /**
     * Zip the members into an upload archive, then unzip it and wrap it as a {@link DecryptedArchive}, exactly as
     * UploadFetcher would.
     */
    private DecryptedArchive openArchive(String recordId, Map<String, String> members) throws IOException {
        File archiveFile = new File(tempDir, recordId + ".zip");
        try (ZipOutputStream zip = new ZipOutputStream(new FileOutputStream(archiveFile))) {
            for (Map.Entry<String, String> member : members.entrySet()) {
                zip.putNextEntry(new ZipEntry(member.getKey()));
                zip.write(member.getValue().getBytes(StandardCharsets.UTF_8));
                zip.closeEntry();
            }
        }

        File unzipDir = new File(tempDir, recordId);
        if (!unzipDir.mkdirs() && !unzipDir.isDirectory()) {
            fail("could not create " + unzipDir);
        }

        Map<String, File> unzippedFiles = new LinkedHashMap<>();
        Map<String, JsonNode> jsonFiles = new LinkedHashMap<>();
        ObjectMapper objectMapper = new ObjectMapper();
        try (ZipInputStream zip = new ZipInputStream(Files.newInputStream(archiveFile.toPath()))) {
            ZipEntry entry;
            while ((entry = zip.getNextEntry()) != null) {
                if (entry.isDirectory()) {
                    continue;
                }
                String name = new File(entry.getName()).getName();
                File out = new File(unzipDir, name);
                copy(zip, out);
                unzippedFiles.put(name, out);
                if (name.toLowerCase().endsWith(".json")) {
                    try {
                        jsonFiles.put(name, objectMapper.readTree(out));
                    } catch (IOException ex) {
                        // Same contract as UploadFetcher: a file that isn't valid JSON simply isn't in the JSON map.
                    }
                }
            }
        }

        HealthDataRecordEx3 record = mock(HealthDataRecordEx3.class);
        when(record.getId()).thenReturn(recordId);
        when(record.getHealthCode()).thenReturn(HEALTH_CODE);
        when(record.getMetadata()).thenReturn(new HashMap<String, String>());
        return new DecryptedArchive(record, null, archiveFile, unzippedFiles, jsonFiles);
    }

    // -----------------------------------------------------------------------------------------------------------
    // Comparison
    // -----------------------------------------------------------------------------------------------------------

    /**
     * Values come back from Parquet normalised by {@link ParquetTableReader} (INTEGER → Long, DECIMAL → Double, TEXT →
     * String). Compare by the column's declared type rather than by {@code equals}.
     */
    private static boolean valuesMatch(Column column, Object expected, Object actual) {
        if (expected == null || actual == null) {
            return expected == null && actual == null;
        }
        switch (column.getType()) {
            case INTEGER:
                return ((Number) expected).longValue() == ((Number) actual).longValue();
            case DECIMAL:
                return Math.abs(((Number) expected).doubleValue() - ((Number) actual).doubleValue()) <= EPSILON;
            case BOOLEAN:
                return expected.equals(actual);
            case TEXT:
            case DATETIME:
            default:
                return textMatches(expected.toString(), actual.toString());
        }
    }

    /** JSON columns hold the payload verbatim by content, not bytes: compare those as parsed trees. */
    private static boolean textMatches(String expected, String actual) {
        if (expected.equals(actual)) {
            return true;
        }
        if (!looksLikeJson(expected) || !looksLikeJson(actual)) {
            return false;
        }
        try {
            ObjectMapper objectMapper = new ObjectMapper();
            return objectMapper.readTree(expected).equals(objectMapper.readTree(actual));
        } catch (IOException ex) {
            return false;
        }
    }

    private static boolean looksLikeJson(String value) {
        String trimmed = value.trim();
        return trimmed.startsWith("[") || trimmed.startsWith("{");
    }

    private static void copy(InputStream in, File dest) throws IOException {
        try (OutputStream out = new FileOutputStream(dest)) {
            byte[] buffer = new byte[8192];
            int read;
            while ((read = in.read(buffer)) != -1) {
                out.write(buffer, 0, read);
            }
        }
    }

    private static void deleteRecursively(File file) {
        File[] children = file.listFiles();
        if (children != null) {
            for (File child : children) {
                deleteRecursively(child);
            }
        }
        file.delete();
    }
}
