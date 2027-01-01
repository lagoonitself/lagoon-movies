package com.freedooom.tv;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/** The films currently held by the turbo engine. Data lives for this run of the app only. */
final class TurboCache {
    interface Logger {
        void log(String message);
    }

    private static volatile Logger logger = m -> {};

    private final File dir; // null: memory only
    private final long budgetBytes;
    private final int memorySlots;
    final TurboFile.Tuning tuning;
    private final Map<String, Entry> entries = new HashMap<>();
    private final Set<String> unsupported = new HashSet<>();
    private final ExecutorService background = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "lagoon-turbo-prepare");
        t.setDaemon(true);
        return t;
    });

    private static final class Entry {
        final CountDownLatch opened = new CountDownLatch(1);
        volatile TurboFile file;
        volatile IOException error;
    }

    TurboCache(File dir, long budgetBytes, int memorySlots, TurboFile.Tuning tuning) {
        this.dir = dir;
        this.budgetBytes = budgetBytes;
        this.memorySlots = memorySlots;
        this.tuning = tuning;
        if (dir != null) {
            dir.mkdirs();
            File[] stale = dir.listFiles((d, name) -> name.endsWith(".turbo"));
            if (stale != null) for (File f : stale) f.delete();
        }
    }

    static void setLogger(Logger l) {
        logger = l;
    }

    static void log(String message) {
        logger.log(message);
    }

    static boolean supports(String url) {
        if (url == null) return false;
        String lower = url.toLowerCase(Locale.ROOT);
        return (lower.startsWith("https://") || lower.startsWith("http://"))
            && !lower.contains("video-downloads.googleusercontent.com")
            && !StreamSniffer.isHls(url) && !StreamSniffer.isDash(url)
            && !lower.endsWith(".vtt") && !lower.endsWith(".srt") && !lower.endsWith(".ass");
    }

    /** The open film for this address, or null when its server cannot do ranges. */
    TurboFile get(String url, Map<String, String> headers) throws IOException {
        if (!supports(url) || (tuning.tlsOnly && !url.toLowerCase(Locale.ROOT).startsWith("https://"))) return null;
        Entry e;
        boolean mine = false;
        synchronized (entries) {
            if (unsupported.contains(url)) return null;
            e = entries.get(url);
            if (e != null && (e.error != null || (e.file != null && e.file.isClosed()))) e = null;
            if (e == null) {
                e = new Entry();
                entries.put(url, e);
                mine = true;
            }
        }
        if (mine) {
            TurboFile file = null;
            try {
                file = new TurboFile(url, headers, store(), tuning);
                java.util.concurrent.Future<List<String>> others = background.submit(() -> ArchiveMirrors.find(url));
                file.open();
                e.file = file;
                trim(url);
                final TurboFile opened = file;
                // Seek tables usually sit at the end. Fetch that along with the start instead of after reading it.
                file.hintRange(file.length() - 256 * 1024, 256 * 1024);
                background.execute(() -> {
                    try {
                        for (String other : others.get()) opened.addMirror(other, Collections.<String, String>emptyMap());
                    } catch (InterruptedException | java.util.concurrent.ExecutionException ignored) {}
                });
                background.execute(() -> prepare(opened));
            } catch (IOException | RuntimeException error) {
                e.error = error instanceof IOException ? (IOException) error : new IOException(error);
                if (file != null) file.close();
                if (String.valueOf(error.getMessage()).startsWith("Server ignores")) {
                    synchronized (entries) {
                        unsupported.add(url);
                    }
                }
            } finally {
                e.opened.countDown();
            }
        } else {
            try {
                if (!e.opened.await(20, TimeUnit.SECONDS)) throw new IOException("Timed out opening the film");
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted");
            }
        }
        if (e.file == null) {
            synchronized (entries) {
                if (unsupported.contains(url)) return null;
            }
            throw e.error != null ? e.error : new IOException("Could not open the film");
        }
        e.file.usedAtMs = System.currentTimeMillis();
        return e.file;
    }

    /** The film if it is already open. Never waits. */
    TurboFile peek(String url) {
        synchronized (entries) {
            Entry e = entries.get(url);
            return e == null || e.file == null || e.file.isClosed() ? null : e.file;
        }
    }

    /** Whether the server turned this address down for good: expired, forbidden or gone. */
    boolean refused(String url) {
        synchronized (entries) {
            Entry e = entries.get(url);
            return e != null && e.error != null && String.valueOf(e.error.getMessage()).matches("HTTP (401|403|404|410)");
        }
    }

    /** Frees one film's memory. */
    void drop(String url) {
        TurboFile file;
        synchronized (entries) {
            Entry e = entries.get(url);
            if (e == null || e.file == null) return;
            entries.remove(url);
            file = e.file;
        }
        file.close();
    }

    /** Opens a film before it is played: start, seek table and the spot where playback will begin. */
    void prepare(String url, Map<String, String> headers, double resumeSec) {
        background.execute(() -> {
            try {
                TurboFile f = get(url, headers);
                if (f == null) return;
                if (resumeSec > 1) f.expectResume();
                for (int i = 0; i < 80 && f.index == null && !f.indexed && !f.isClosed(); i++) Thread.sleep(50L);
                // Players read everything up to the first picture before they go anywhere. Cover art and fonts can make that long.
                if (f.index != null) f.hintRange(0L, Math.min(f.index.offsetFor(0) + 256 * 1024, 8L * 1024 * 1024));
                f.hintTime(resumeSec);
            } catch (IOException | InterruptedException ignored) {}
        });
    }

    private void prepare(TurboFile file) {
        try {
            file.index = SeekIndex.read(file);
            if (file.index != null) log("Seek map ready: " + file.index.size() + " points");
        } catch (IOException | RuntimeException e) {
            log("No seek map: " + e.getMessage());
        } finally {
            file.indexed = true;
        }
    }

    private TurboFile.Store store() throws IOException {
        if (dir != null) {
            // Never take more than a fifth of what is free.
            long room = Math.min(budgetBytes, dir.getUsableSpace() / 5);
            int slots = (int) Math.min(8192, room / tuning.keep / TurboFile.SLAB);
            if (slots >= 128) {
                return new TurboFile.DiskStore(File.createTempFile("film", ".turbo", dir), slots);
            }
        }
        return new TurboFile.MemoryStore(memorySlots);
    }

    private void trim(String keep) {
        List<TurboFile> old = new ArrayList<>();
        synchronized (entries) {
            List<Map.Entry<String, Entry>> open = new ArrayList<>();
            for (Map.Entry<String, Entry> e : entries.entrySet()) {
                if (e.getValue().file != null && !e.getKey().equals(keep)) open.add(e);
            }
            open.sort((a, b) -> Long.compare(b.getValue().file.usedAtMs, a.getValue().file.usedAtMs));
            for (int i = tuning.keep - 1; i < open.size(); i++) {
                old.add(open.get(i).getValue().file);
                entries.remove(open.get(i).getKey());
            }
        }
        for (TurboFile f : old) f.close();
    }

    /** The app ends. */
    void close() {
        List<TurboFile> all = new ArrayList<>();
        synchronized (entries) {
            for (Entry e : entries.values()) if (e.file != null) all.add(e.file);
            entries.clear();
        }
        for (TurboFile f : all) f.closeNow();
    }
}
