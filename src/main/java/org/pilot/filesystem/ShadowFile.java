package org.pilot.filesystem;

import org.pilot.PilotUtil;

import java.io.File;
import java.io.FileDescriptor;
import java.io.FileFilter;
import java.io.FileNotFoundException;
import java.io.FileOutputStream;
import java.io.FilenameFilter;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Static counterparts of the java.io.File methods that touch the disk: file.m(args) becomes
 * ShadowFile.m(file, args). The for* methods translate the file argument of stream constructors.
 */
public final class ShadowFile {
    private ShadowFile() {
    }

    private static boolean pilot() {
        return PilotUtil.isDryRun();
    }

    private static ShadowFileSystem fs() {
        return ShadowFileSystem.current();
    }

    private static File read(File f) {
        return pilot() ? fs().forRead(f.toPath()).toFile() : f;
    }

    // ---- constructor arguments ----

    /** FileInputStream and FileReader. */
    public static File forRead(File f) {
        return f == null ? null : ReusedFile.settle(read(f));
    }

    public static String forRead(String f) {
        if (f == null) {
            return null;
        }
        File at = forRead(new File(f));
        return pilot() ? at.getPath() : f;
    }

    /** FileOutputStream, FileWriter and PrintWriter. */
    public static File forWrite(File f, boolean append) throws FileNotFoundException {
        ReusedFile.settle(f);
        if (f == null || !pilot()) {
            return f;
        }
        try {
            return fs().forWrite(f.toPath(), append).toFile();
        } catch (IOException e) {
            throw (FileNotFoundException) new FileNotFoundException(f + ": " + e).initCause(e);
        }
    }

    public static File forWrite(File f) throws FileNotFoundException {
        return forWrite(f, false);
    }

    public static String forWrite(String f, boolean append) throws FileNotFoundException {
        if (f == null) {
            return null;
        }
        File at = forWrite(new File(f), append);
        return pilot() ? at.getPath() : f;
    }

    public static String forWrite(String f) throws FileNotFoundException {
        return forWrite(f, false);
    }

    /** new FileOutputStream(f, append) for a translated f. */
    public static FileOutputStream create(File f, boolean append) throws FileNotFoundException {
        return f == null || pilot() ? new FileOutputStream(f, append) : ReusedFileStream.create(f, append);
    }

    public static FileOutputStream create(File f) throws FileNotFoundException {
        return create(f, false);
    }

    public static FileOutputStream create(String f, boolean append) throws FileNotFoundException {
        return create(f == null ? null : new File(f), append);
    }

    public static FileOutputStream create(String f) throws FileNotFoundException {
        return create(f, false);
    }

    public static FileChannel getChannel(FileOutputStream out) {
        return ReusedFileStream.settle(out).getChannel();
    }

    public static FileDescriptor getFD(FileOutputStream out) throws IOException {
        return ReusedFileStream.settle(out).getFD();
    }

    /** RandomAccessFile. */
    public static File forAccess(File f, String mode) throws FileNotFoundException {
        if (f == null || "r".equals(mode)) {
            return forRead(f);
        }
        return forWrite(f, true);
    }

    public static String forAccess(String f, String mode) throws FileNotFoundException {
        if (f == null) {
            return null;
        }
        File at = forAccess(new File(f), mode);
        return pilot() ? at.getPath() : f;
    }

    // ---- methods of File ----

    public static boolean exists(File f) {
        return read(f).exists();
    }

    public static boolean isFile(File f) {
        return read(f).isFile();
    }

    public static boolean isDirectory(File f) {
        return read(f).isDirectory();
    }

    public static boolean canRead(File f) {
        return read(f).canRead();
    }

    public static boolean canWrite(File f) {
        return read(f).canWrite();
    }

    public static long length(File f) {
        return ReusedFile.settle(read(f)).length();
    }

    public static long lastModified(File f) {
        return read(f).lastModified();
    }

    public static boolean setLastModified(File f, long time) {
        if (!pilot()) {
            return f.setLastModified(time);
        }
        try {
            return fs().exists(f.toPath()) && fs().forWrite(f.toPath(), true).toFile().setLastModified(time);
        } catch (IOException e) {
            return false;
        }
    }

    public static boolean createNewFile(File f) throws IOException {
        if (!pilot()) {
            return f.createNewFile();
        }
        if (fs().exists(f.toPath())) {
            return false;
        }
        Files.createFile(fs().forWrite(f.toPath(), false));
        return true;
    }

    public static boolean delete(File f) {
        if (!pilot()) {
            return f.delete();
        }
        try {
            fs().delete(f.toPath());
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    /** Pilot files are in the shadow directory, which is kept after the end of the JVM. */
    public static void deleteOnExit(File f) {
        if (!pilot()) {
            f.deleteOnExit();
        }
    }

    public static boolean mkdir(File f) {
        if (!pilot()) {
            return f.mkdir();
        }
        try {
            fs().createDirectory(f.toPath());
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    public static boolean mkdirs(File f) {
        if (!pilot()) {
            return f.mkdirs();
        }
        if (fs().exists(f.toPath())) {
            return false;
        }
        try {
            fs().createDirectories(f.toPath());
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    public static boolean renameTo(File f, File target) {
        if (!pilot()) {
            return f.renameTo(target);
        }
        try {
            fs().move(f.toPath(), target.toPath(), true);
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    public static String[] list(File f) {
        return list(f, null);
    }

    public static String[] list(File f, FilenameFilter filter) {
        if (!pilot()) {
            return f.list(filter);
        }
        if (!isDirectory(f)) {
            return null;
        }
        List<String> names = new ArrayList<>();
        for (Path p : ShadowFiles.children(f.toPath())) {
            String name = p.getFileName().toString();
            if (filter == null || filter.accept(f, name)) {
                names.add(name);
            }
        }
        return names.toArray(new String[0]);
    }

    public static File[] listFiles(File f) {
        return listFiles(f, (FilenameFilter) null);
    }

    public static File[] listFiles(File f, FilenameFilter filter) {
        String[] names = list(f, filter);
        if (names == null) {
            return null;
        }
        File[] files = new File[names.length];
        for (int i = 0; i < files.length; i++) {
            files[i] = new File(f, names[i]);
        }
        return files;
    }

    public static File[] listFiles(File f, FileFilter filter) {
        File[] files = listFiles(f);
        if (files == null || filter == null) {
            return files;
        }
        List<File> accepted = new ArrayList<>();
        for (File file : files) {
            if (filter.accept(file)) {
                accepted.add(file);
            }
        }
        return accepted.toArray(new File[0]);
    }

    public static long getUsableSpace(File f) {
        return read(f).getUsableSpace();
    }
}
