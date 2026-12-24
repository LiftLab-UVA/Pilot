package org.pilot.filesystem;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;

/** A {@link ReusedFile} for code that needs a FileOutputStream. */
final class ReusedFileStream extends FileOutputStream {
    /** The stream that compares the data, or that writes to the file. */
    private final OutputStream to;

    private ReusedFileStream(File f) throws FileNotFoundException {
        super(f);
        to = ReusedFile.start(f.toPath(), new OutputStream() {
            @Override
            public void write(int b) throws IOException {
                ReusedFileStream.super.write(b);
            }

            @Override
            public void write(byte[] b, int off, int len) throws IOException {
                ReusedFileStream.super.write(b, off, len);
            }

            @Override
            public void close() throws IOException {
                ReusedFileStream.super.close();
            }
        });
    }

    /** new FileOutputStream(f, append) in production. */
    static FileOutputStream create(File f, boolean append) throws FileNotFoundException {
        return !append && ReusedFile.isCandidate(f.toPath()) ? new ReusedFileStream(f) : new FileOutputStream(f, append);
    }

    /** Called before the descriptor or the channel of the file is used. */
    static FileOutputStream settle(FileOutputStream f) {
        if (f instanceof ReusedFileStream && ((ReusedFileStream) f).to instanceof ReusedFile) {
            ((ReusedFile) ((ReusedFileStream) f).to).settled();
        }
        return f;
    }

    @Override
    public void write(int b) throws IOException {
        to.write(b);
    }

    @Override
    public void write(byte[] b) throws IOException {
        to.write(b, 0, b.length);
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
        to.write(b, off, len);
    }

    @Override
    public void close() throws IOException {
        if (to != null) { // the finalizer also sees files that could not be opened
            to.close();
        }
    }
}
