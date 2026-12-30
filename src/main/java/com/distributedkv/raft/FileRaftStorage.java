package com.distributedkv.raft;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * File-backed {@link RaftStorage}. StorageManager previously returned null
 * here ("TODO: Implement concrete RaftStorage"), so no Raft node could start.
 *
 * Layout under the group directory:
 *   term.txt       current term
 *   voted-for.txt  voted-for candidate (absent/empty = none)
 *   log.dat        serialized List&lt;LogEntry&gt;, rewritten atomically per write
 *   snapshot-*.snap  snapshots written by Snapshot.save
 *
 * Rewriting the whole log file per append is O(n) and only suitable for
 * small/demo workloads; it is correct and crash-atomic via rename.
 */
public class FileRaftStorage implements RaftStorage {

    private final String groupId;
    private final Path dir;
    private final List<LogEntry> entries = new ArrayList<>();

    public FileRaftStorage(String groupId, String dataPath) {
        this.groupId = groupId;
        this.dir = Paths.get(dataPath);
    }

    @Override
    public synchronized void initialize() throws IOException {
        Files.createDirectories(dir);
        entries.clear();
        Path logFile = dir.resolve("log.dat");
        if (Files.exists(logFile) && Files.size(logFile) > 0) {
            try (ObjectInputStream ois = new ObjectInputStream(Files.newInputStream(logFile))) {
                @SuppressWarnings("unchecked")
                List<LogEntry> loaded = (List<LogEntry>) ois.readObject();
                entries.addAll(loaded);
            } catch (ClassNotFoundException e) {
                throw new IOException("Corrupt Raft log for group " + groupId, e);
            }
        }
    }

    @Override
    public synchronized long readCurrentTerm() throws IOException {
        Path f = dir.resolve("term.txt");
        if (!Files.exists(f)) {
            return 0;
        }
        String text = new String(Files.readAllBytes(f), StandardCharsets.UTF_8).trim();
        return text.isEmpty() ? 0 : Long.parseLong(text);
    }

    @Override
    public synchronized void writeCurrentTerm(long term) throws IOException {
        Files.createDirectories(dir);
        Files.write(dir.resolve("term.txt"),
                Long.toString(term).getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public synchronized String readVotedFor() throws IOException {
        Path f = dir.resolve("voted-for.txt");
        if (!Files.exists(f)) {
            return null;
        }
        String text = new String(Files.readAllBytes(f), StandardCharsets.UTF_8).trim();
        return text.isEmpty() ? null : text;
    }

    @Override
    public synchronized void writeVotedFor(String votedFor) throws IOException {
        Files.createDirectories(dir);
        Files.write(dir.resolve("voted-for.txt"),
                (votedFor == null ? "" : votedFor).getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public synchronized List<LogEntry> readLogEntries(long fromIndex) {
        return entries.stream()
                .filter(e -> e.getIndex() >= fromIndex)
                .collect(Collectors.toList());
    }

    @Override
    public synchronized void writeLogEntry(LogEntry entry) throws IOException {
        entries.removeIf(e -> e.getIndex() >= entry.getIndex());
        entries.add(entry);
        persistLog();
    }

    @Override
    public synchronized void writeLogEntries(List<LogEntry> newEntries) throws IOException {
        for (LogEntry entry : newEntries) {
            entries.removeIf(e -> e.getIndex() >= entry.getIndex());
            entries.add(entry);
        }
        entries.sort(Comparator.comparingLong(LogEntry::getIndex));
        persistLog();
    }

    @Override
    public synchronized void truncateLog(long index) throws IOException {
        entries.removeIf(e -> e.getIndex() > index);
        persistLog();
    }

    private void persistLog() throws IOException {
        Files.createDirectories(dir);
        Path tmp = dir.resolve("log.dat.tmp");
        try (ObjectOutputStream oos = new ObjectOutputStream(Files.newOutputStream(tmp))) {
            oos.writeObject(new ArrayList<>(entries));
        }
        Files.move(tmp, dir.resolve("log.dat"),
                StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }

    @Override
    public synchronized Path writeSnapshot(Snapshot snapshot) throws IOException {
        return snapshot.save(dir.toString());
    }

    @Override
    public synchronized Snapshot readLatestSnapshot() throws IOException {
        List<Snapshot> snapshots = listSnapshots();
        return snapshots.isEmpty() ? null : snapshots.get(snapshots.size() - 1);
    }

    @Override
    public synchronized List<Snapshot> listSnapshots() throws IOException {
        if (!Files.isDirectory(dir)) {
            return new ArrayList<>();
        }
        List<Snapshot> snapshots = new ArrayList<>();
        try (Stream<Path> stream = Files.list(dir)) {
            List<Path> files = stream
                    .filter(p -> p.getFileName().toString().endsWith(".snap"))
                    .sorted()
                    .collect(Collectors.toList());
            for (Path file : files) {
                try {
                    snapshots.add(Snapshot.load(file));
                } catch (ClassNotFoundException e) {
                    throw new IOException("Corrupt snapshot " + file, e);
                }
            }
        }
        snapshots.sort(Comparator.comparingLong(
                s -> s.getMetadata().getLastIncludedIndex()));
        return snapshots;
    }

    @Override
    public synchronized void deleteSnapshot(Snapshot snapshot) throws IOException {
        if (snapshot.getSnapshotFile() != null) {
            Files.deleteIfExists(snapshot.getSnapshotFile().toPath());
        }
    }

    @Override
    public synchronized Snapshot readSnapshot(long index) throws IOException {
        for (Snapshot snapshot : listSnapshots()) {
            if (snapshot.getMetadata().getLastIncludedIndex() == index) {
                return snapshot;
            }
        }
        return null;
    }

    @Override
    public synchronized void clear() throws IOException {
        entries.clear();
        if (Files.isDirectory(dir)) {
            try (Stream<Path> stream = Files.list(dir)) {
                for (Path file : stream.collect(Collectors.toList())) {
                    Files.deleteIfExists(file);
                }
            }
        }
    }

    @Override
    public void close() {
        // Files are written synchronously; nothing to flush.
    }
}
