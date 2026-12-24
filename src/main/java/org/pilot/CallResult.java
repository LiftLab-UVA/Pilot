package org.pilot;

import org.pilot.filesystem.ReusedFile;
import org.pilot.filesystem.RunFile;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Serializable;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Collection;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * What a method did in a pilot run: the value that it returned, the primitive fields and strings of
 * its object that it changed, and the file that it wrote. In production, the call can be replaced by
 * these effects if the inputs are the same.
 *
 * The effects are determined by comparing the state before and after the call. A method that
 * replaces another object in a field, or for which the file is not clear, is not reused.
 */
public final class CallResult implements Serializable {
    private static final long serialVersionUID = 1;
    private static final Logger LOG = LoggerFactory.getLogger(CallResult.class);

    Object value;
    /** New values by CLASS.FIELD. */
    private final Map<String, Object> changes = new LinkedHashMap<>();
    private ReusedFile.Version version;

    private transient Object self;
    private transient Map<Field, Object> before;
    private transient Map<RunFile, Long> open;
    private transient RunFile file;

    CallResult(Object self) {
        this.self = self;
        before = state(self);
        open = new IdentityHashMap<>();
        RunFile.open().forEach(f -> open.put(f, f.written()));
    }

    /** The fields of o in the current run. References are represented by the object of production. */
    private static Map<Field, Object> state(Object o) {
        Map<Field, Object> state = new LinkedHashMap<>();
        try {
            for (Class<?> c = o == null ? null : o.getClass(); c != null && State.isInstrumented(c);
                    c = c.getSuperclass()) {
                for (Field f : c.getDeclaredFields()) {
                    if (!Modifier.isStatic(f.getModifiers()) && !Modifier.isFinal(f.getModifiers())
                            && !f.getName().contains("$")) {
                        f.setAccessible(true);
                        Object v = State.currentValue(o, f);
                        state.put(f, isValue(f) ? v : State.original(v));
                    }
                }
            }
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
        return state;
    }

    private static boolean isValue(Field f) {
        return f.getType().isPrimitive() || f.getType() == String.class;
    }

    /**
     * Called after the method has returned.
     *
     * @return whether the call can be replaced
     */
    boolean finish(Object result) {
        value = result;
        for (Map.Entry<Field, Object> e : state(self).entrySet()) {
            Field f = e.getKey();
            Object old = before.get(f);
            if (!isValue(f) && old != e.getValue()) {
                LOG.info("A result is not reused, because the method has changed {}", f);
                return false;
            }
            if (isValue(f) && !Objects.equals(old, e.getValue())) {
                changes.put(f.getDeclaringClass().getName() + "." + f.getName(), e.getValue());
            }
        }
        List<RunFile> files = new ArrayList<>();
        for (Map.Entry<RunFile, Long> e : open.entrySet()) {
            if (e.getValue() == 0) {
                files.add(e.getKey()); // the method may have written data that is still in a buffer
            } else if (e.getKey().written() > e.getValue()) {
                return false; // only a part of the file
            }
        }
        if (files.size() > 1) {
            return false;
        }
        file = files.isEmpty() ? null : files.get(0);
        self = null;
        before = null;
        open = null;
        return true;
    }

    boolean hasFile() {
        return file != null;
    }

    /** Called at the end of the run: determines the final versions of the files. */
    static void complete(Collection<CallResult> results) {
        Map<RunFile, Integer> calls = new IdentityHashMap<>();
        results.forEach(r -> calls.merge(r.file, 1, Integer::sum));
        for (CallResult r : results) {
            try {
                if (calls.get(r.file) == 1) { // otherwise each call has written a part
                    r.version = r.file.version();
                }
            } catch (IOException e) {
                LOG.debug("The file of a result does not exist any more", e);
            }
        }
    }

    boolean isComplete() {
        return version != null;
    }

    /**
     * Production: applies the effects to o, the object of the method.
     *
     * @return false if this is not possible, in which case nothing is changed
     */
    boolean apply(Object o) throws IOException {
        Map<Field, Object> fields = new LinkedHashMap<>();
        for (Class<?> c = o == null ? null : o.getClass(); c != null; c = c.getSuperclass()) {
            for (Field f : changes.isEmpty() ? new Field[0] : c.getDeclaredFields()) {
                String name = c.getName() + "." + f.getName();
                if (changes.containsKey(name)) {
                    f.setAccessible(true);
                    fields.put(f, changes.get(name));
                }
            }
        }
        if (fields.size() != changes.size() || version != null && !ReusedFile.complete(version)) {
            return false;
        }
        for (Map.Entry<Field, Object> e : fields.entrySet()) {
            try {
                e.getKey().set(o, e.getValue());
            } catch (IllegalAccessException x) {
                throw new IllegalStateException(x);
            }
        }
        return true;
    }
}
