package org.pilot.filesystem;

import org.pilot.PilotUtil;
import org.pilot.concurrency.PilotRuns;
import org.pilot.concurrency.ThreadManager;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;

/** Files.newOutputStream in a pilot run: records how much is written and whether the file is complete. */
public final class RunFile extends OutputStream {
    private static final Map<Integer, Queue<RunFile>> OPEN = new ConcurrentHashMap<>();

    static {
        ThreadManager.onCleanup(OPEN::remove);
    }

    private final int run = PilotUtil.getPilotID();
    private final Thread opener = Thread.currentThread();
    private final Path path;
    private final OutputStream out;
    private volatile long written;
    private volatile boolean failed;
    private volatile boolean complete;

    RunFile(Path path, OutputStream out) {
        this.path = path;
        this.out = out;
        OPEN.computeIfAbsent(run, k -> new ConcurrentLinkedQueue<>()).add(this);
    }

    /** The files that the calling thread has opened and not yet closed. */
    public static List<RunFile> open() {
        List<RunFile> open = new ArrayList<>();
        for (RunFile f : OPEN.getOrDefault(PilotUtil.getPilotID(), new ConcurrentLinkedQueue<>())) {
            if (f.opener == Thread.currentThread()) {
                open.add(f);
            }
        }
        return open;
    }

    public long written() {
        return written;
    }

    /** What identifies the content of the file after the run, or null if the run did not complete it. */
    public ReusedFile.Version version() throws IOException {
        return complete ? ReusedFile.Version.of(path) : null;
    }

    @Override
    public void write(int b) throws IOException {
        write(new byte[]{(byte) b}, 0, 1);
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
        boolean done = false;
        try {
            out.write(b, off, len);
            written += len;
            done = true;
        } finally {
            failed |= !done;
        }
    }

    @Override
    public void flush() throws IOException {
        out.flush();
    }

    @Override
    public void close() throws IOException {
        // The runtime closes the files that are still open at the end of the run. These may lack buffered data.
        if (!failed && !PilotRuns.isAborted(run)) {
            complete = true;
        }
        Queue<RunFile> open = OPEN.get(run);
        if (open != null) {
            open.remove(this);
        }
        out.close();
    }
}
