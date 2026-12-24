package org.pilot.filesystem;

import org.pilot.PilotConfig;
import org.pilot.concurrency.ThreadManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.DirectoryStream;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayDeque;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.Map;

/**
 * The files that finished pilot runs have written, by name. If production writes a file with the
 * same content, it takes over the file of the run, see {@link ReusedFile}. The directory is
 * ignored, because systems put times or numbers into the names of directories.
 */
final class WrittenFiles {
    private static final Logger LOG = LoggerFactory.getLogger(WrittenFiles.class);
    /** For smaller files, writing the data again is faster than the comparison. */
    static final long MIN_BYTES = 64 << 10;

    /** The latest file first. */
    private static final Map<String, Deque<Path>> BY_NAME = new HashMap<>();
    private static volatile boolean empty = true;

    static {
        ThreadManager.onCleanup(id -> add(ShadowFileSystem.directory(id), Long.MAX_VALUE));
        // The process may have been restarted since the pilot run.
        long start = ManagementFactory.getRuntimeMXBean().getStartTime();
        try (DirectoryStream<Path> runs = Files.newDirectoryStream(ShadowFileSystem.base(), "[0-9]*")) {
            for (Path run : runs) {
                add(run, start);
            }
        } catch (IOException e) {
            LOG.debug("No files of earlier pilot runs: {}", e.toString());
        }
    }

    private WrittenFiles() {
    }

    /** Registers the files of every run when it ends. */
    static void observe() {
        // done by the static initializer
    }

    private static void add(Path run, long before) {
        if (!PilotConfig.cacheEnabled() || !Files.isDirectory(run)) {
            return;
        }
        try {
            Files.walkFileTree(run, new SimpleFileVisitor<Path>() {
                @Override
                public FileVisitResult visitFile(Path p, BasicFileAttributes a) {
                    if (a.isRegularFile() && a.size() >= MIN_BYTES && a.lastModifiedTime().toMillis() < before) {
                        giveBack(p);
                    }
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFileFailed(Path p, IOException e) {
                    return FileVisitResult.CONTINUE;
                }
            });
        } catch (IOException e) {
            LOG.info("Cannot look for the files of a pilot run: {}", e.toString());
        }
    }

    static boolean has(Path name) {
        if (empty || name == null) {
            return false;
        }
        synchronized (BY_NAME) {
            return BY_NAME.containsKey(name.toString());
        }
    }

    /** Finds a file with this name that was not tried yet, or null. The file is reserved for the caller. */
    static Path take(Path name, Collection<Path> tried) {
        synchronized (BY_NAME) {
            Deque<Path> files = BY_NAME.get(name.toString());
            if (files == null) {
                return null;
            }
            for (Path p : files) {
                if (!tried.contains(p)) {
                    files.remove(p);
                    clean(name.toString(), files);
                    return p;
                }
            }
            return null;
        }
    }

    static void giveBack(Path p) {
        if (Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS)) {
            synchronized (BY_NAME) {
                BY_NAME.computeIfAbsent(p.getFileName().toString(), k -> new ArrayDeque<>()).addFirst(p);
                empty = false;
            }
        }
    }

    /** Called before the files of a run are deleted. */
    static void forget(Path run) {
        synchronized (BY_NAME) {
            BY_NAME.values().forEach(files -> files.removeIf(p -> p.startsWith(run)));
            BY_NAME.values().removeIf(Collection::isEmpty);
            empty = BY_NAME.isEmpty();
        }
    }

    private static void clean(String name, Deque<Path> files) {
        if (files.isEmpty()) {
            BY_NAME.remove(name);
            empty = BY_NAME.isEmpty();
        }
    }

    /**
     * Whether a file may still be written by this process, for example by a phantom thread that has not
     * noticed the end of its run. Without /proc this is unknown.
     */
    static boolean isOpenForWriting(Path file) {
        try {
            Path real = file.toRealPath();
            try (DirectoryStream<Path> open = Files.newDirectoryStream(Paths.get("/proc/self/fd"))) {
                for (Path fd : open) {
                    if (real.equals(target(fd)) && isWritable(fd.getFileName().toString())) {
                        return true;
                    }
                }
            }
            for (String line : Files.readAllLines(Paths.get("/proc/self/maps"),
                    java.nio.charset.StandardCharsets.ISO_8859_1)) {
                if (line.contains(" rw-s ") && line.endsWith("/" + real.getFileName())) {
                    return true;
                }
            }
            return false;
        } catch (IOException | RuntimeException e) {
            return true;
        }
    }

    private static Path target(Path fd) {
        try {
            return Files.readSymbolicLink(fd);
        } catch (IOException e) {
            return null; // closed in the meantime
        }
    }

    private static boolean isWritable(String fd) throws IOException {
        for (String line : Files.readAllLines(Paths.get("/proc/self/fdinfo", fd))) {
            if (line.startsWith("flags:")) {
                return (Long.parseLong(line.substring(6).trim(), 8) & 3) != 0;
            }
        }
        return true;
    }
}
