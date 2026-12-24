package org.pilot.hooks;

import org.apache.commons.io.FileUtils;
import org.pilot.PilotUtil;
import org.pilot.filesystem.ReusedFile;
import org.pilot.filesystem.ShadowFiles;

import java.io.File;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.file.FileVisitResult;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;

/** Replacements for the methods of commons-io FileUtils that the target system uses. */
public final class PilotFileUtils {
    private PilotFileUtils() {
    }

    public static void deleteDirectory(File dir) throws IOException {
        if (PilotUtil.isDryRun()) {
            if (ShadowFiles.exists(dir.toPath())) {
                deleteTree(dir.toPath());
            }
        } else {
            FileUtils.deleteDirectory(dir);
        }
    }

    public static boolean deleteQuietly(File f) {
        if (!PilotUtil.isDryRun()) {
            return FileUtils.deleteQuietly(f);
        }
        if (f == null || !ShadowFiles.exists(f.toPath())) {
            return false;
        }
        try {
            deleteTree(f.toPath());
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    public static void forceDelete(File f) throws IOException {
        if (PilotUtil.isDryRun()) {
            deleteTree(f.toPath());
        } else {
            FileUtils.forceDelete(f);
        }
    }

    public static void forceMkdir(File dir) throws IOException {
        if (PilotUtil.isDryRun()) {
            ShadowFiles.createDirectories(dir.toPath());
        } else {
            FileUtils.forceMkdir(dir);
        }
    }

    public static void cleanDirectory(File dir) throws IOException {
        if (PilotUtil.isDryRun()) {
            deleteTree(dir.toPath());
            ShadowFiles.createDirectories(dir.toPath());
        } else {
            FileUtils.cleanDirectory(dir);
        }
    }

    public static void copyFile(File from, File to) throws IOException {
        if (PilotUtil.isDryRun()) {
            if (to.getParentFile() != null) {
                ShadowFiles.createDirectories(to.getParentFile().toPath());
            }
            ShadowFiles.copy(from.toPath(), to.toPath(), java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        } else {
            FileUtils.copyFile(ReusedFile.settle(from), to);
        }
    }

    public static byte[] readFileToByteArray(File f) throws IOException {
        return PilotUtil.isDryRun() ? ShadowFiles.readAllBytes(f.toPath()) : FileUtils.readFileToByteArray(ReusedFile.settle(f));
    }

    public static String readFileToString(File f, Charset cs) throws IOException {
        return PilotUtil.isDryRun() ? new String(ShadowFiles.readAllBytes(f.toPath()), cs)
                : FileUtils.readFileToString(ReusedFile.settle(f), cs);
    }

    public static void writeByteArrayToFile(File f, byte[] data) throws IOException {
        if (PilotUtil.isDryRun()) {
            if (f.getParentFile() != null) {
                ShadowFiles.createDirectories(f.getParentFile().toPath());
            }
            ShadowFiles.write(f.toPath(), data);
        } else {
            FileUtils.writeByteArrayToFile(f, data);
        }
    }

    public static void write(File f, CharSequence data, Charset cs) throws IOException {
        writeStringToFile(f, data == null ? null : data.toString(), cs);
    }

    public static void writeStringToFile(File f, String data, Charset cs) throws IOException {
        writeByteArrayToFile(f, (data == null ? "" : data).getBytes(cs));
    }

    private static void deleteTree(Path root) throws IOException {
        ShadowFiles.walkFileTree(root, new SimpleFileVisitor<Path>() {
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                ShadowFiles.delete(file);
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult postVisitDirectory(Path dir, IOException e) throws IOException {
                ShadowFiles.delete(dir);
                return FileVisitResult.CONTINUE;
            }
        });
    }
}
