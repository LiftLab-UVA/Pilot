package org.pilot;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** Access to the shadow fields that the engine has added to a class: f$shadow and f$run for f. */
final class ShadowFields {
    private static final sun.misc.Unsafe UNSAFE = LibraryCopy.UNSAFE;

    /** The shadow fields of one class that hold references. */
    private static final class Layout {
        final List<long[]> instance = new ArrayList<>();
        final List<long[]> statics = new ArrayList<>();
        Object staticBase;
    }

    private static final ClassValue<Layout> LAYOUTS = new ClassValue<Layout>() {
        @Override
        protected Layout computeValue(Class<?> c) {
            Layout l = new Layout();
            for (Field f : c.getDeclaredFields()) {
                if (!f.getName().endsWith("$shadow") || f.getType().isPrimitive()) {
                    continue;
                }
                Field run;
                try {
                    run = c.getDeclaredField(f.getName().substring(0, f.getName().length() - 6) + "run");
                } catch (NoSuchFieldException e) {
                    continue; // not a field of the engine
                }
                if (Modifier.isStatic(f.getModifiers())) {
                    l.staticBase = UNSAFE.staticFieldBase(f);
                    l.statics.add(new long[]{UNSAFE.staticFieldOffset(f), UNSAFE.staticFieldOffset(run)});
                } else {
                    l.instance.add(new long[]{UNSAFE.objectFieldOffset(f), UNSAFE.objectFieldOffset(run)});
                }
            }
            return l;
        }
    };

    private ShadowFields() {
    }

    /** Clears the values that the run has left in an object, or in the static fields of a class. */
    static void release(Object o, int pilotId) {
        if (o instanceof Class) {
            Layout l = LAYOUTS.get((Class<?>) o);
            release(l.staticBase, l.statics, pilotId);
            return;
        }
        for (Class<?> c = o.getClass(); c != null; c = c.getSuperclass()) {
            release(o, LAYOUTS.get(c).instance, pilotId);
        }
    }

    /** Reads a field like a phantom thread, but without a copy if the run has not used it yet. */
    static Object current(Object owner, Field f, int pilotId) throws ReflectiveOperationException {
        Field[] shadow = SHADOWS.get(f.getDeclaringClass()).computeIfAbsent(f.getName(), n -> {
            try {
                Field[] both = {f.getDeclaringClass().getDeclaredField(n + "$shadow"),
                        f.getDeclaringClass().getDeclaredField(n + "$run")};
                both[0].setAccessible(true);
                both[1].setAccessible(true);
                return both;
            } catch (NoSuchFieldException e) {
                return new Field[0];
            }
        });
        return shadow.length > 0 && shadow[1].getInt(owner) == pilotId ? shadow[0].get(owner) : f.get(owner);
    }

    private static final ClassValue<Map<String, Field[]>> SHADOWS = new ClassValue<Map<String, Field[]>>() {
        @Override
        protected Map<String, Field[]> computeValue(Class<?> c) {
            return new ConcurrentHashMap<>();
        }
    };

    private static void release(Object base, List<long[]> fields, int pilotId) {
        for (long[] f : fields) {
            if (UNSAFE.getIntVolatile(base, f[1]) == pilotId) {
                UNSAFE.putIntVolatile(base, f[1], 0); // cleared first, so that a leftover thread calls State again
                UNSAFE.putObjectVolatile(base, f[0], null);
            }
        }
    }

    // ---- access without the generated code ----

    private static final ClassValue<Map<String, Method>> ACCESSORS = new ClassValue<Map<String, Method>>() {
        @Override
        protected Map<String, Method> computeValue(Class<?> c) {
            Map<String, Method> m = new HashMap<>();
            for (Method a : c.getDeclaredMethods()) {
                if (a.isSynthetic() && (a.getName().endsWith("$get") || a.getName().endsWith("$set"))) {
                    a.setAccessible(true);
                    m.put(a.getName(), a);
                }
            }
            return m;
        }
    };

    static Method accessor(Field f, String kind) {
        return ACCESSORS.get(f.getDeclaringClass()).get(f.getName() + kind);
    }

    static Object invoke(Method accessor, Field f, Object owner, Object... value) throws IllegalAccessException {
        List<Object> args = new ArrayList<>(Arrays.asList(value));
        if (!Modifier.isStatic(f.getModifiers())) {
            args.add(0, owner);
        }
        try {
            return accessor.invoke(null, args.toArray());
        } catch (InvocationTargetException e) {
            if (e.getCause() instanceof Error) {
                throw (Error) e.getCause();
            }
            throw (RuntimeException) e.getCause();
        }
    }

    private static final class Address {
        private final Field field;
        private final long shadow;

        Address(Field field, long shadow) {
            this.field = field;
            this.shadow = shadow;
        }
    }

    private static final Address NONE = new Address(null, -1);
    /** By updater. */
    private static final WeakIdentityMap<Object, Address> ADDRESSES = new WeakIdentityMap<>();

    static long offset(Object updater, Object owner) {
        Address a = ADDRESSES.computeIfAbsent(updater, () -> address(updater));
        if (a == NONE) {
            return -1;
        }
        try {
            invoke(accessor(a.field, "$get"), a.field, owner); // the first use in a run copies the value
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
        return a.shadow;
    }

    private static Address address(Object updater) {
        try {
            Field offset = CopySession.field(updater, "offset");
            offset.setAccessible(true);
            Class<?> c = (Class<?>) CopySession.valueOf(updater, "tclass");
            for (Field f : c.getDeclaredFields()) {
                if (!Modifier.isStatic(f.getModifiers()) && UNSAFE.objectFieldOffset(f) == offset.getLong(updater)
                        && accessor(f, "$get") != null) {
                    return new Address(f, UNSAFE.objectFieldOffset(c.getDeclaredField(f.getName() + "$shadow")));
                }
            }
            return NONE; // a field of a library
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Cannot find the field of " + updater.getClass(), e);
        }
    }
}
