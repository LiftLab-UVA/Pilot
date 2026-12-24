package org.pilot.filesystem;

import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;

/** Stands for a file lock that production holds. Releasing it affects only the pilot run. */
public final class PilotFileLock extends FileLock {
    private volatile boolean valid = true;

    public PilotFileLock(FileChannel channel, long position, long size, boolean shared) {
        super(channel, position, size, shared);
    }

    @Override
    public boolean isValid() {
        return valid;
    }

    @Override
    public void release() {
        valid = false;
    }
}
