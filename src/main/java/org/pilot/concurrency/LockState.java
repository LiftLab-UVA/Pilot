package org.pilot.concurrency;

import org.pilot.State;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.concurrent.locks.AbstractQueuedSynchronizer;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/** Reads the hold counts of other threads, for which the locks of the JDK have no public methods. */
final class LockState {
    private static final Field LOCK = field(ReentrantLock.class, "sync");
    private static final Field READ_WRITE_LOCK = field(ReentrantReadWriteLock.class, "sync");
    private static final Class<?> SYNC = READ_WRITE_LOCK.getType();
    private static final Field READERS = field(SYNC, "readHolds");
    private static final Field FIRST_READER = field(SYNC, "firstReader");
    private static final Field FIRST_READER_COUNT = field(SYNC, "firstReaderHoldCount");
    private static final Method STATE;

    static {
        try {
            STATE = AbstractQueuedSynchronizer.class.getDeclaredMethod("getState");
            STATE.setAccessible(true);
        } catch (NoSuchMethodException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private LockState() {
    }

    private static Field field(Class<?> c, String name) {
        try {
            Field f = c.getDeclaredField(name);
            f.setAccessible(true);
            return f;
        } catch (NoSuchFieldException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    /** The hold count of the owner. */
    static int holds(ReentrantLock l) {
        try {
            return (int) STATE.invoke(LOCK.get(l));
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    /** The hold count of the thread that has locked l for writing. */
    static int writeHolds(ReentrantReadWriteLock l) {
        try {
            return (int) STATE.invoke(READ_WRITE_LOCK.get(l)) & 0xffff;
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    /** How often t, which is waiting, has locked l for reading. */
    static int readHolds(ReentrantReadWriteLock l, Thread t) {
        try {
            Object sync = READ_WRITE_LOCK.get(l);
            if (FIRST_READER.get(sync) == t) {
                return FIRST_READER_COUNT.getInt(sync);
            }
            Object counter = State.threadLocal(t, (ThreadLocal<?>) READERS.get(sync));
            return counter == null ? 0 : field(counter.getClass(), "count").getInt(counter);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }
}
