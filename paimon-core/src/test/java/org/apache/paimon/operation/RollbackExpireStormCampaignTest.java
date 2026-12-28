/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.paimon.operation;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.KeyValue;
import org.apache.paimon.Snapshot;
import org.apache.paimon.TestFileStore;
import org.apache.paimon.fs.Path;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.tag.TagTimeExpire;
import org.apache.paimon.utils.FailingFileIO;
import org.apache.paimon.utils.TraceableFileIO;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Storm campaign for snapshot/tag/rollback/expire file-lifecycle correctness.
 *
 * <p>Invariant under test: every snapshot retained in [earliest, latest], and every snapshot
 * referenced by a live tag, must be fully readable (all its data files physically present).
 * Randomized operation sequences (append / overwrite / tag / rollback_to_as_latest /
 * expire-snapshots / expire-tags / delete-tag) with frequent compaction explore interleavings; a
 * second mode injects artificial IO failures via {@link FailingFileIO}.
 *
 * <p>Reproduce a single campaign with {@code -Dstorm.seed=N} (add {@code -Dstorm.faults=true} for
 * the fault mode). On violation the full operation log and seed are printed.
 *
 * <p>Fault mode limitations (FailingFileIO test infrastructure, not Paimon behavior): it cannot
 * read authority-less paths returned by directory listing, so tag listing based operations
 * (expire-snapshots' tagged-snapshot collection, TagTimeExpire) run failure-free; TTL expiry is
 * simulated with equivalent deleteTag calls. Faults target tag creation, rollback commits and tag
 * deletion.
 */
class RollbackExpireStormCampaignTest extends FileStoreCommitTestBase {

    private static final int DEFAULT_SEEDS = 12;
    private static final int DEFAULT_OPS = 150;

    private TestFileStore store;
    private FileStoreTable table;
    private Random rng;
    private List<String> opLog;
    private int tagCounter;
    private boolean faults;
    private boolean faultActive;
    // harness-tracked live tags: TagManager.tags() lists the tag directory and FailingFileIO
    // cannot read authority-less listing paths, so the campaign keeps its own bookkeeping
    private final java.util.Set<String> liveTags = new java.util.TreeSet<>();
    private final Map<String, Duration> tagTtls = new HashMap<>();

    @Test
    public void stormCampaignClean() throws Exception {
        int seeds = intProperty("storm.seeds", DEFAULT_SEEDS);
        int ops = intProperty("storm.ops", DEFAULT_OPS);
        Long single = longProperty("storm.seed");
        List<String> violations = new ArrayList<>();
        for (long seed = single != null ? single : 1;
                seed <= (single != null ? single : seeds);
                seed++) {
            try {
                runCampaign(seed, ops, false);
            } catch (AssertionError e) {
                System.out.println(
                        e.getMessage().substring(0, Math.min(300, e.getMessage().length())));
                violations.add(e.getMessage());
            }
        }
        assertThat(violations).as("storm campaign violations").isEmpty();
    }

    @Test
    public void stormCampaignFaults() throws Exception {
        int seeds = intProperty("storm.fault.seeds", 3);
        int ops = intProperty("storm.fault.ops", 120);
        Long single = longProperty("storm.seed");
        boolean runFaults = single == null || booleanProperty("storm.faults");
        if (!runFaults) {
            return;
        }
        List<String> violations = new ArrayList<>();
        for (long seed = single != null ? single : 1;
                seed <= (single != null ? single : seeds);
                seed++) {
            try {
                runCampaign(seed, ops, true);
            } catch (AssertionError e) {
                System.out.println(
                        e.getMessage().substring(0, Math.min(300, e.getMessage().length())));
                violations.add(e.getMessage());
            }
        }
        assertThat(violations).as("storm campaign (faults) violations").isEmpty();
    }

    private void runCampaign(long seed, int ops, boolean withFaults) throws Exception {
        // isolate each seed in its own directory so single-seed replay is faithful
        java.nio.file.Path seedDir = tempDir.resolve("seed-" + seed);
        java.nio.file.Files.createDirectories(seedDir);
        tempDir = seedDir;

        rng = new Random(seed);
        opLog = new ArrayList<>();
        tagCounter = 0;
        faults = withFaults;
        liveTags.clear();
        tagTtls.clear();

        Map<String, String> options = new HashMap<>();
        // frequent compaction so DELETE+ADD file lifecycles appear early and often
        options.put(CoreOptions.NUM_SORTED_RUNS_COMPACTION_TRIGGER.key(), "2");
        if (withFaults) {
            // setup runs failure-free; operations toggle the rate per type
            FailingFileIO.reset(failingName(), 3000, 1_000_000);
        }
        store = createStore(withFaults, 1, CoreOptions.ChangelogProducer.NONE, options);
        String root =
                (withFaults ? FailingFileIO.SCHEME : TraceableFileIO.SCHEME)
                        + "://"
                        + (withFaults ? failingName() : "")
                        + tempDir.toString();
        table = FileStoreTableFactory.create(store.fileIO(), new Path(root));

        log("CAMPAIGN seed=" + seed + " ops=" + ops + " faults=" + withFaults);
        for (int i = 0; i < ops; i++) {
            try {
                executeOp(i);
            } catch (Exception e) {
                if (!withFaults) {
                    throw violation(seed, i, "operation threw in clean mode", e);
                }
                log(i + " OP-FAILED " + rootCause(e));
            }
            // checks and metadata listings run failure-free (FailingFileIO cannot handle
            // authority-less paths returned by directory listing); faults target the
            // lifecycle mutations themselves
            setFaultRate(false);
            cheapCheck(seed, i);
            if (i % 10 == 9) {
                fullCheck(seed, i);
            }
        }
        fullCheck(seed, ops);
        long failedOps = opLog.stream().filter(l -> l.contains("OP-FAILED")).count();
        System.out.println(
                "CAMPAIGN seed="
                        + seed
                        + " PASSED ops="
                        + ops
                        + " faults="
                        + withFaults
                        + " failedOps="
                        + failedOps
                        + " liveTags="
                        + liveTags.size());
        log("CAMPAIGN seed=" + seed + " PASSED");
    }

    private void executeOp(int i) throws Exception {
        int pick = rng.nextInt(100);
        if (pick < 36) {
            append(i);
        } else if (pick < 44) {
            overwrite(i);
        } else if (pick < 58) {
            tag(i);
        } else if (pick < 68) {
            rollback(i);
        } else if (pick < 84) {
            expireSnapshots(i);
        } else if (pick < 92) {
            expireTags(i);
        } else {
            deleteTag(i);
        }
    }

    private void append(int i) throws Exception {
        setFaultRate(false);
        List<KeyValue> kvs = new ArrayList<>();
        int n = 1 + rng.nextInt(3);
        for (int j = 0; j < n; j++) {
            kvs.add(gen.next());
        }
        List<Snapshot> created = store.commitData(kvs, gen::getPartition, kv -> 0);
        log(i + " APPEND n=" + n + " snapshots=" + ids(created));
    }

    private void overwrite(int i) throws Exception {
        setFaultRate(false);
        List<KeyValue> kvs = new ArrayList<>();
        int n = 1 + rng.nextInt(2);
        for (int j = 0; j < n; j++) {
            kvs.add(gen.next());
        }
        List<Snapshot> created =
                store.overwriteData(kvs, gen::getPartition, kv -> 0, Collections.emptyMap());
        log(i + " OVERWRITE n=" + n + " snapshots=" + ids(created));
    }

    private void tag(int i) throws Exception {
        setFaultRate(true);
        Snapshot latest = store.snapshotManager().latestSnapshot();
        if (latest == null) {
            append(i);
            return;
        }
        Duration ttl;
        int t = rng.nextInt(3);
        if (t == 0) {
            ttl = null;
        } else if (t == 1) {
            ttl = Duration.ZERO;
        } else {
            ttl = Duration.ofHours(1);
        }
        String name = "t" + tagCounter++;
        table.tagManager().createTag(latest, name, ttl, Collections.emptyList(), false);
        liveTags.add(name);
        tagTtls.put(name, ttl);
        log(i + " TAG name=" + name + " snapshot=" + latest.id() + " ttl=" + ttl);
    }

    private void rollback(int i) throws Exception {
        setFaultRate(true);
        List<String> names = liveTagNames();
        if (names.isEmpty()) {
            append(i);
            return;
        }
        String name = names.get(rng.nextInt(names.size()));
        boolean success;
        try (TableCommitImpl commit = table.newCommit("storm-rb-" + i)) {
            success = commit.rollbackToAsLatest(table.tagManager().getOrThrow(name));
        }
        log(
                i
                        + " ROLLBACK tag="
                        + name
                        + " success="
                        + success
                        + " latest="
                        + store.snapshotManager().latestSnapshotId());
    }

    private void expireSnapshots(int i) throws Exception {
        // expire internally reads tag directory listing paths, which FailingFileIO cannot
        // handle; run it failure-free and inject faults into tag/rollback/delete-tag instead
        setFaultRate(false);
        int max = 1 + rng.nextInt(3);
        long millis;
        int t = rng.nextInt(3);
        if (t == 0) {
            millis = 0;
        } else if (t == 1) {
            millis = 5;
        } else {
            millis = Long.MAX_VALUE;
        }
        int expired = store.newExpire(1, max, millis).expire();
        log(
                i
                        + " EXPIRE-SNAPSHOTS max="
                        + max
                        + " millis="
                        + millis
                        + " expired="
                        + expired
                        + " earliest="
                        + store.snapshotManager().earliestSnapshotId());
    }

    private void expireTags(int i) throws Exception {
        setFaultRate(true);
        if (faults) {
            // TagTimeExpire lists the tag directory (unsupported by FailingFileIO); simulate
            // TTL expiry with equivalent deleteTag calls on tracked tags
            List<String> expired = new ArrayList<>();
            boolean olderThan = rng.nextBoolean();
            for (String name : new ArrayList<>(liveTags)) {
                Duration ttl = tagTtls.get(name);
                if (olderThan || Duration.ZERO.equals(ttl)) {
                    table.tagManager().deleteTag(name, Collections.emptyList());
                    liveTags.remove(name);
                    tagTtls.remove(name);
                    expired.add(name);
                }
            }
            log(i + " EXPIRE-TAGS(simulated) olderThan=" + olderThan + " expired=" + expired);
            return;
        }
        TagTimeExpire expire =
                TagTimeExpire.create(
                        store.snapshotManager(), table.tagManager(), Collections.emptyList());
        boolean olderThan = rng.nextBoolean();
        if (olderThan) {
            expire.withOlderThanTime(LocalDateTime.now().plusDays(1));
        }
        List<String> expired = expire.expire();
        liveTags.removeAll(expired);
        log(i + " EXPIRE-TAGS olderThan=" + olderThan + " expired=" + expired);
    }

    private void deleteTag(int i) throws Exception {
        setFaultRate(true);
        List<String> names = liveTagNames();
        if (names.isEmpty()) {
            append(i);
            return;
        }
        String name = names.get(rng.nextInt(names.size()));
        table.tagManager().deleteTag(name, Collections.emptyList());
        liveTags.remove(name);
        tagTtls.remove(name);
        log(i + " DELETE-TAG name=" + name);
    }

    private List<String> liveTagNames() {
        return new ArrayList<>(liveTags);
    }

    /**
     * Fault injection is scoped to metadata/lifecycle operations (tag / rollback / expire /
     * delete-tag). Data writes run failure-free so a failed write cannot leak writer streams; the
     * interesting failure surface for this bug is the lifecycle path anyway.
     */
    private void setFaultRate(boolean active) {
        faultActive = active;
        if (faults) {
            FailingFileIO.reset(failingName(), 3000, active ? 40 : 1_000_000);
        }
    }

    /** Latest snapshot must always be readable. */
    private void cheapCheck(long seed, int i) throws Exception {
        Long latest = store.snapshotManager().latestSnapshotId();
        if (latest == null) {
            return;
        }
        try {
            readWithRetry(latest);
        } catch (Exception e) {
            throw violation(seed, i, "latest snapshot " + latest + " unreadable", e);
        }
    }

    /** Every retained snapshot and every tagged snapshot must be readable. */
    private void fullCheck(long seed, int i) throws Exception {
        Long earliest = store.snapshotManager().earliestSnapshotId();
        Long latest = store.snapshotManager().latestSnapshotId();
        if (earliest == null || latest == null) {
            return;
        }
        for (long id = earliest; id <= latest; id++) {
            try {
                readWithRetry(id);
            } catch (Exception e) {
                throw violation(seed, i, "retained snapshot " + id + " unreadable", e);
            }
        }
        for (String name : liveTags) {
            try {
                // read through the tag's own snapshot copy: the original snapshot file may be
                // legitimately expired while the tag keeps its own metadata copy
                readTagWithRetry(name);
            } catch (Exception e) {
                throw violation(seed, i, "tag " + name + " unreadable", e);
            }
        }
    }

    private void readTagWithRetry(String tagName) throws Exception {
        Exception last = null;
        int attempts = faults ? 30 : 3;
        for (int attempt = 0; attempt < attempts; attempt++) {
            try {
                Snapshot tagSnapshot = table.tagManager().getOrThrow(tagName).trimToSnapshot();
                List<org.apache.paimon.manifest.ManifestEntry> entries =
                        store.newScan().withSnapshot(tagSnapshot).plan().files();
                store.readKvsFromManifestEntries(entries, false);
                return;
            } catch (Exception e) {
                last = e;
                if (!containsArtificial(e)) {
                    throw e;
                }
            }
        }
        throw last;
    }

    private void readWithRetry(long snapshotId) throws Exception {
        Exception last = null;
        int attempts = faults ? 30 : 3;
        for (int attempt = 0; attempt < attempts; attempt++) {
            try {
                store.readKvsFromSnapshot(snapshotId);
                return;
            } catch (Exception e) {
                last = e;
                if (!containsArtificial(e)) {
                    throw e;
                }
            }
        }
        throw last;
    }

    private static boolean containsArtificial(Throwable t) {
        while (t != null) {
            if (t instanceof FailingFileIO.ArtificialException) {
                return true;
            }
            t = t.getCause();
        }
        return false;
    }

    private AssertionError violation(long seed, int i, String what, Exception cause) {
        StringBuilder sb = new StringBuilder();
        sb.append("INVARIANT VIOLATION: ").append(what).append('\n');
        sb.append("seed=")
                .append(seed)
                .append(" opIndex=")
                .append(i)
                .append(" faults=")
                .append(faults);
        sb.append("\nreplay: -Dstorm.seed=").append(seed);
        if (faults) {
            sb.append(" -Dstorm.faults=true");
        }
        sb.append("\n---- operation log (last 80) ----\n");
        int from = Math.max(0, opLog.size() - 80);
        for (int j = from; j < opLog.size(); j++) {
            sb.append(opLog.get(j)).append('\n');
        }
        AssertionError error = new AssertionError(sb.toString());
        error.initCause(cause);
        return error;
    }

    private void log(String line) {
        opLog.add(line);
    }

    private static String ids(List<Snapshot> snapshots) {
        return snapshots.stream().map(s -> String.valueOf(s.id())).collect(Collectors.joining(","));
    }

    private static int intProperty(String key, int defaultValue) {
        String value = System.getProperty(key);
        return value == null ? defaultValue : Integer.parseInt(value);
    }

    private static Long longProperty(String key) {
        String value = System.getProperty(key);
        return value == null ? null : Long.parseLong(value);
    }

    private static boolean booleanProperty(String key) {
        return Boolean.parseBoolean(System.getProperty(key));
    }

    private static String rootCause(Throwable t) {
        while (t.getCause() != null) {
            t = t.getCause();
        }
        return t.getClass().getSimpleName() + ": " + t.getMessage();
    }

    private String failingName() {
        try {
            java.lang.reflect.Field f =
                    FileStoreCommitTestBase.class.getDeclaredField("failingName");
            f.setAccessible(true);
            return (String) f.get(this);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
