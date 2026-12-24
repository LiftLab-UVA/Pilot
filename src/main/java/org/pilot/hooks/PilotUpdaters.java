package org.pilot.hooks;

import org.pilot.PilotUtil;
import org.pilot.State;

import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.function.BinaryOperator;
import java.util.function.IntBinaryOperator;
import java.util.function.IntUnaryOperator;
import java.util.function.LongBinaryOperator;
import java.util.function.LongUnaryOperator;
import java.util.function.UnaryOperator;

/**
 * Replacements for the atomic field updaters, which access a field by its address. A run uses the
 * address of the shadow instead.
 */
@SuppressWarnings({"unchecked", "rawtypes"})
public final class PilotUpdaters {
    private static final sun.misc.Unsafe UNSAFE = State.unsafe();

    private PilotUpdaters() {
    }

    /** @return the address of the shadow in o, or -1 to use the updater itself */
    private static long shadow(Object updater, Object o) {
        return PilotUtil.isDryRun() ? State.shadowOffset(updater, o) : -1;
    }

    // ---- AtomicIntegerFieldUpdater ----

    public static int get(AtomicIntegerFieldUpdater u, Object o) {
        long at = shadow(u, o);
        return at < 0 ? u.get(o) : UNSAFE.getIntVolatile(o, at);
    }

    public static boolean compareAndSet(AtomicIntegerFieldUpdater u, Object o, int expected, int v) {
        long at = shadow(u, o);
        return at < 0 ? u.compareAndSet(o, expected, v) : UNSAFE.compareAndSwapInt(o, at, expected, v);
    }

    public static boolean weakCompareAndSet(AtomicIntegerFieldUpdater u, Object o, int expected, int v) {
        return compareAndSet(u, o, expected, v);
    }

    public static void set(AtomicIntegerFieldUpdater u, Object o, int v) {
        long at = shadow(u, o);
        if (at < 0) {
            u.set(o, v);
        } else {
            UNSAFE.putIntVolatile(o, at, v);
        }
    }

    public static void lazySet(AtomicIntegerFieldUpdater u, Object o, int v) {
        long at = shadow(u, o);
        if (at < 0) {
            u.lazySet(o, v);
        } else {
            UNSAFE.putIntVolatile(o, at, v);
        }
    }

    public static int getAndUpdate(AtomicIntegerFieldUpdater u, Object o, IntUnaryOperator f) {
        while (true) {
            int old = get(u, o);
            if (compareAndSet(u, o, old, f.applyAsInt(old))) {
                return old;
            }
        }
    }

    public static int updateAndGet(AtomicIntegerFieldUpdater u, Object o, IntUnaryOperator f) {
        while (true) {
            int old = get(u, o);
            int v = f.applyAsInt(old);
            if (compareAndSet(u, o, old, v)) {
                return v;
            }
        }
    }

    public static int getAndAccumulate(AtomicIntegerFieldUpdater u, Object o, int x, IntBinaryOperator f) {
        return getAndUpdate(u, o, old -> f.applyAsInt(old, x));
    }

    public static int accumulateAndGet(AtomicIntegerFieldUpdater u, Object o, int x, IntBinaryOperator f) {
        return updateAndGet(u, o, old -> f.applyAsInt(old, x));
    }

    public static int getAndSet(AtomicIntegerFieldUpdater u, Object o, int v) {
        return getAndUpdate(u, o, old -> v);
    }

    public static int getAndIncrement(AtomicIntegerFieldUpdater u, Object o) {
        return getAndUpdate(u, o, old -> old + 1);
    }

    public static int getAndDecrement(AtomicIntegerFieldUpdater u, Object o) {
        return getAndUpdate(u, o, old -> old - 1);
    }

    public static int incrementAndGet(AtomicIntegerFieldUpdater u, Object o) {
        return updateAndGet(u, o, old -> old + 1);
    }

    public static int decrementAndGet(AtomicIntegerFieldUpdater u, Object o) {
        return updateAndGet(u, o, old -> old - 1);
    }

    public static int getAndAdd(AtomicIntegerFieldUpdater u, Object o, int x) {
        return getAndUpdate(u, o, old -> old + x);
    }

    public static int addAndGet(AtomicIntegerFieldUpdater u, Object o, int x) {
        return updateAndGet(u, o, old -> old + x);
    }

    // ---- AtomicLongFieldUpdater ----

    public static long get(AtomicLongFieldUpdater u, Object o) {
        long at = shadow(u, o);
        return at < 0 ? u.get(o) : UNSAFE.getLongVolatile(o, at);
    }

    public static boolean compareAndSet(AtomicLongFieldUpdater u, Object o, long expected, long v) {
        long at = shadow(u, o);
        return at < 0 ? u.compareAndSet(o, expected, v) : UNSAFE.compareAndSwapLong(o, at, expected, v);
    }

    public static boolean weakCompareAndSet(AtomicLongFieldUpdater u, Object o, long expected, long v) {
        return compareAndSet(u, o, expected, v);
    }

    public static void set(AtomicLongFieldUpdater u, Object o, long v) {
        long at = shadow(u, o);
        if (at < 0) {
            u.set(o, v);
        } else {
            UNSAFE.putLongVolatile(o, at, v);
        }
    }

    public static void lazySet(AtomicLongFieldUpdater u, Object o, long v) {
        long at = shadow(u, o);
        if (at < 0) {
            u.lazySet(o, v);
        } else {
            UNSAFE.putLongVolatile(o, at, v);
        }
    }

    public static long getAndUpdate(AtomicLongFieldUpdater u, Object o, LongUnaryOperator f) {
        while (true) {
            long old = get(u, o);
            if (compareAndSet(u, o, old, f.applyAsLong(old))) {
                return old;
            }
        }
    }

    public static long updateAndGet(AtomicLongFieldUpdater u, Object o, LongUnaryOperator f) {
        while (true) {
            long old = get(u, o);
            long v = f.applyAsLong(old);
            if (compareAndSet(u, o, old, v)) {
                return v;
            }
        }
    }

    public static long getAndAccumulate(AtomicLongFieldUpdater u, Object o, long x, LongBinaryOperator f) {
        return getAndUpdate(u, o, old -> f.applyAsLong(old, x));
    }

    public static long accumulateAndGet(AtomicLongFieldUpdater u, Object o, long x, LongBinaryOperator f) {
        return updateAndGet(u, o, old -> f.applyAsLong(old, x));
    }

    public static long getAndSet(AtomicLongFieldUpdater u, Object o, long v) {
        return getAndUpdate(u, o, old -> v);
    }

    public static long getAndIncrement(AtomicLongFieldUpdater u, Object o) {
        return getAndUpdate(u, o, old -> old + 1);
    }

    public static long getAndDecrement(AtomicLongFieldUpdater u, Object o) {
        return getAndUpdate(u, o, old -> old - 1);
    }

    public static long incrementAndGet(AtomicLongFieldUpdater u, Object o) {
        return updateAndGet(u, o, old -> old + 1);
    }

    public static long decrementAndGet(AtomicLongFieldUpdater u, Object o) {
        return updateAndGet(u, o, old -> old - 1);
    }

    public static long getAndAdd(AtomicLongFieldUpdater u, Object o, long x) {
        return getAndUpdate(u, o, old -> old + x);
    }

    public static long addAndGet(AtomicLongFieldUpdater u, Object o, long x) {
        return updateAndGet(u, o, old -> old + x);
    }

    // ---- AtomicReferenceFieldUpdater ----

    public static Object get(AtomicReferenceFieldUpdater u, Object o) {
        long at = shadow(u, o);
        return at < 0 ? u.get(o) : UNSAFE.getObjectVolatile(o, at);
    }

    public static boolean compareAndSet(AtomicReferenceFieldUpdater u, Object o, Object expected, Object v) {
        long at = shadow(u, o);
        return at < 0 ? u.compareAndSet(o, expected, v) : UNSAFE.compareAndSwapObject(o, at, expected, v);
    }

    public static boolean weakCompareAndSet(AtomicReferenceFieldUpdater u, Object o, Object expected, Object v) {
        return compareAndSet(u, o, expected, v);
    }

    public static void set(AtomicReferenceFieldUpdater u, Object o, Object v) {
        long at = shadow(u, o);
        if (at < 0) {
            u.set(o, v);
        } else {
            UNSAFE.putObjectVolatile(o, at, v);
        }
    }

    public static void lazySet(AtomicReferenceFieldUpdater u, Object o, Object v) {
        long at = shadow(u, o);
        if (at < 0) {
            u.lazySet(o, v);
        } else {
            UNSAFE.putObjectVolatile(o, at, v);
        }
    }

    public static Object getAndUpdate(AtomicReferenceFieldUpdater u, Object o, UnaryOperator f) {
        while (true) {
            Object old = get(u, o);
            if (compareAndSet(u, o, old, f.apply(old))) {
                return old;
            }
        }
    }

    public static Object updateAndGet(AtomicReferenceFieldUpdater u, Object o, UnaryOperator f) {
        while (true) {
            Object old = get(u, o);
            Object v = f.apply(old);
            if (compareAndSet(u, o, old, v)) {
                return v;
            }
        }
    }

    public static Object getAndAccumulate(AtomicReferenceFieldUpdater u, Object o, Object x, BinaryOperator f) {
        return getAndUpdate(u, o, old -> f.apply(old, x));
    }

    public static Object accumulateAndGet(AtomicReferenceFieldUpdater u, Object o, Object x, BinaryOperator f) {
        return updateAndGet(u, o, old -> f.apply(old, x));
    }

    public static Object getAndSet(AtomicReferenceFieldUpdater u, Object o, Object v) {
        return getAndUpdate(u, o, old -> v);
    }
}
