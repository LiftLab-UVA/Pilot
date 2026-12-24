package org.pilot.filesystem;

import org.pilot.PilotConfig;
import org.pilot.PilotUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Copy-on-write view of the file system for one pilot run.
 *
 * The file /a/b appears as SHADOW_DIR/PILOT_ID/a/b once the run creates or modifies it. Reads use
 * the shadow file if there is one and the production file otherwise. Deletions are recorded as
 * whiteouts. Application objects always keep production paths; only the actual I/O is redirected.
 */
public final class ShadowFileSystem {
    private static final Logger LOG = LoggerFactory.getLogger(ShadowFileSystem.class);
    private static final Map<Integer, ShadowFileSystem> RUNS = new ConcurrentHashMap<>();

    private final Path root;
    private final Set<Path> whiteouts = ConcurrentHashMap.newKeySet();

    private ShadowFileSystem(Path root) {
        this.root = root;
    }

    /** View of the current run. */
    static ShadowFileSystem current() {
        int id = PilotUtil.getPilotID();
        if (id == 0) {
            throw new IllegalStateException("not in a pilot run");
        }
        ShadowFileSystem fs = RUNS.get(id);
        if (fs == null) {
            synchronized (RUNS) { // not computeIfAbsent: create() removes older runs from the map
                fs = RUNS.get(id);
                if (fs == null) {
                    fs = create(id);
                    RUNS.put(id, fs);
                }
            }
        }
        return fs;
    }

    /** The files of a run. */
    static Path directory(int id) {
        return base().resolve(String.valueOf(id));
    }

    private static ShadowFileSystem create(int id) {
        Path root;
        WrittenFiles.observe();
        try {
            Files.createDirectories(PilotConfig.shadowDir());
            root = directory(id);
            discardOldRuns(id);
            WrittenFiles.forget(root);
            deleteTree(root);
            Files.createDirectories(root);
        } catch (IOException e) {
            throw new IllegalStateException("Cannot create a shadow directory in " + PilotConfig.shadowDir(), e);
        }
        return new ShadowFileSystem(root);
    }

    private static volatile Path base;

    /** The shadow directory without symbolic links. */
    static Path base() {
        Path b = base;
        if (b == null) {
            b = resolveLinks(PilotConfig.shadowDir());
            base = b;
        }
        return b;
    }

    /**
     * A unique name for every file: absolute, and without symbolic links to directories. A link in the
     * last component is kept, because operations such as delete apply to the link itself.
     */
    private static Path normalize(Path p) {
        Path abs = p.toAbsolutePath().normalize();
        Path parent = abs.getParent();
        return parent == null ? abs : resolveLinks(parent).resolve(abs.getFileName());
    }

    /** Resolves the links in the part of the path that exists in production. */
    private static Path resolveLinks(Path abs) {
        for (Path p = abs; p != null; p = p.getParent()) {
            try {
                return p.toRealPath().resolve(p.relativize(abs)).normalize();
            } catch (IOException e) {
                // the file does not exist, but its parent may
            }
        }
        return abs;
    }

    private static boolean isShadow(Path abs) {
        return abs.startsWith(base());
    }

    /**
     * The result of toRealPath() in production, so that the shadow location is not visible to the
     * application.
     */
    Path realPath(Path p, LinkOption... options) throws IOException {
        Path abs = normalize(p);
        Path at = readable(abs);
        if (isShadow(abs) || !at.startsWith(base())) {
            return at.toRealPath(options);
        }
        if (!present(at)) {
            throw new NoSuchFileException(p.toString());
        }
        return abs;
    }

    /** Location of p inside the shadow tree, whether or not it exists. */
    Path shadow(Path p) {
        return shadowOf(normalize(p));
    }

    // The following methods expect a path from normalize().

    private Path shadowOf(Path abs) {
        return isShadow(abs) ? abs : root.resolve(abs.getRoot().relativize(abs));
    }

    private boolean whitedOut(Path abs) {
        for (Path a = abs; a != null; a = a.getParent()) {
            if (whiteouts.contains(a)) {
                return true;
            }
        }
        return false;
    }

    private static boolean present(Path p) {
        return Files.exists(p, LinkOption.NOFOLLOW_LINKS);
    }

    private Path readable(Path abs) {
        Path s = shadowOf(abs);
        return isShadow(abs) || present(s) || whitedOut(abs) ? s : abs;
    }

    /** Path to read p from. For a deleted or missing file, a path that does not exist. */
    Path forRead(Path p) {
        return readable(normalize(p));
    }

    boolean exists(Path p) {
        return Files.exists(forRead(p));
    }

    /**
     * Path to write p to.
     *
     * @param keepContent whether the old content is needed, i.e. the file is not truncated
     */
    synchronized Path forWrite(Path p, boolean keepContent) throws IOException {
        Path abs = normalize(p);
        Path s = shadowOf(abs);
        if (isShadow(abs)) {
            return s;
        }
        Path source = readable(abs);
        makeParent(abs);
        boolean link = Files.isSymbolicLink(s) || Files.isRegularFile(s) && linkCount(s) > 1;
        if (link || !present(s)) {
            if (Files.isRegularFile(source)) {
                Path tmp = Files.createTempFile(s.getParent(), ".pilot", ".tmp");
                if (keepContent) {
                    // Includes the time, because Lucene checks whether its lock file was modified.
                    Files.copy(source, tmp, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.COPY_ATTRIBUTES);
                }
                Files.move(tmp, s, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } else if (Files.isDirectory(source)) {
                Files.createDirectories(s);
            }
        }
        return s;
    }

    private static int linkCount(Path p) {
        try {
            return ((Number) Files.getAttribute(p, "unix:nlink")).intValue();
        } catch (IOException | UnsupportedOperationException e) {
            return 1;
        }
    }

    /** Creates the shadow parent directory if the parent exists in the merged view. */
    private void makeParent(Path abs) throws IOException {
        Path parent = abs.getParent();
        if (parent == null) {
            return;
        }
        if (!Files.isDirectory(readable(parent))) {
            throw new NoSuchFileException(parent.toString());
        }
        Files.createDirectories(shadowOf(parent));
    }

    synchronized void createDirectory(Path p) throws IOException {
        if (exists(p)) {
            throw new java.nio.file.FileAlreadyExistsException(p.toString());
        }
        makeParent(normalize(p));
        Files.createDirectory(shadow(p));
    }

    synchronized void createDirectories(Path p) throws IOException {
        Path abs = normalize(p);
        if (Files.isDirectory(forRead(abs))) {
            return;
        }
        if (exists(abs)) {
            throw new java.nio.file.FileAlreadyExistsException(p.toString());
        }
        if (abs.getParent() != null) {
            createDirectories(abs.getParent());
        }
        createDirectory(abs);
    }

    synchronized void delete(Path p) throws IOException {
        Path abs = normalize(p);
        Path at = forRead(abs);
        if (!present(at)) {
            throw new NoSuchFileException(p.toString());
        }
        if (Files.isDirectory(at, LinkOption.NOFOLLOW_LINKS) && !list(abs).isEmpty()) {
            throw new java.nio.file.DirectoryNotEmptyException(p.toString());
        }
        if (!isShadow(abs)) {
            whiteouts.add(abs);
        }
        // A directory that is empty in the merged view may still contain shadow files.
        deleteTree(shadow(abs));
    }

    /**
     * Makes link show the content of existing without copying it. A write to one of them creates a
     * separate copy.
     */
    synchronized void link(Path link, Path existing) throws IOException {
        if (exists(link)) {
            throw new java.nio.file.FileAlreadyExistsException(link.toString());
        }
        Path source = forRead(existing);
        if (!Files.isRegularFile(source)) {
            throw new NoSuchFileException(existing.toString());
        }
        makeParent(normalize(link));
        if (source.startsWith(root)) {
            // Not a symbolic link, which would dangle if the run deletes or replaces its own file later.
            Files.createLink(shadow(link), source.toRealPath());
        } else {
            Files.createSymbolicLink(shadow(link), source.toRealPath());
        }
    }

    synchronized void move(Path source, Path target, boolean replace) throws IOException {
        Path from = normalize(source);
        Path to = normalize(target);
        if (from.equals(to)) {
            return;
        }
        if (!exists(from)) {
            throw new NoSuchFileException(source.toString());
        }
        if (exists(to)) {
            if (!replace) {
                throw new java.nio.file.FileAlreadyExistsException(target.toString());
            }
            delete(to);
        }
        makeParent(to);
        copyUp(from);
        Files.move(shadow(from), shadow(to));
        if (!isShadow(from)) {
            whiteouts.add(from);
        }
        // Hides a production directory that existed at the target.
        if (!isShadow(to) && present(to)) {
            whiteouts.add(to);
        }
    }

    /** Copies a file or a whole directory into the shadow tree. */
    private void copyUp(Path abs) throws IOException {
        if (Files.isDirectory(forRead(abs))) {
            List<Path> children = list(abs);
            Files.createDirectories(shadow(abs));
            for (Path child : children) {
                copyUp(child);
            }
        } else if (!present(shadow(abs))) {
            makeParent(abs);
            Files.createSymbolicLink(shadow(abs), abs.toRealPath());
        }
    }

    /** Children in the merged view, as production paths, sorted by name. */
    List<Path> list(Path dir) throws IOException {
        Path abs = normalize(dir);
        Path at = forRead(abs);
        if (!Files.isDirectory(at)) {
            throw present(at) ? new java.nio.file.NotDirectoryException(dir.toString())
                    : new NoSuchFileException(dir.toString());
        }
        TreeMap<String, Path> children = new TreeMap<>();
        if (!isShadow(abs) && !whitedOut(abs) && Files.isDirectory(abs)) {
            collect(abs, dir, children);
            Iterator<String> names = children.keySet().iterator();
            while (names.hasNext()) {
                if (whiteouts.contains(abs.resolve(names.next()))) {
                    names.remove();
                }
            }
        }
        Path s = shadow(abs);
        if (Files.isDirectory(s)) {
            collect(s, dir, children);
        }
        return new ArrayList<>(children.values());
    }

    private static void collect(Path from, Path as, Map<String, Path> into) throws IOException {
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(from)) {
            for (Path e : entries) {
                String name = e.getFileName().toString();
                into.put(name, as.resolve(name));
            }
        }
    }

    /** Deletes a real directory tree; never follows links. */
    static void deleteTree(Path p) throws IOException {
        if (!present(p)) {
            return;
        }
        if (!isShadow(normalize(p))) {
            throw new IOException("refusing to delete " + p + " outside the shadow directory");
        }
        Files.walkFileTree(p, new SimpleFileVisitor<Path>() {
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                Files.delete(file);
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult postVisitDirectory(Path dir, IOException e) throws IOException {
                if (e != null) {
                    throw e;
                }
                Files.delete(dir);
                return FileVisitResult.CONTINUE;
            }
        });
    }

    /** Deletes the files of runs older than the last one, on every node that a new run reaches. */
    private static void discardOldRuns(int currentId) {
        Path base = base();
        if (!Files.isDirectory(base)) {
            return;
        }
        try (DirectoryStream<Path> runs = Files.newDirectoryStream(base)) {
            for (Path run : runs) {
                String name = run.getFileName().toString();
                if (name.matches("\\d+") && Integer.parseInt(name) < currentId - 1) {
                    RUNS.remove(Integer.parseInt(name));
                    WrittenFiles.forget(run);
                    deleteTree(run);
                }
            }
        } catch (IOException e) {
            LOG.warn("Cannot delete old shadow files in {}", base, e);
        }
    }
}
