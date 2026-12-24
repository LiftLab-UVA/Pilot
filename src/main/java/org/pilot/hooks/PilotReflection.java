package org.pilot.hooks;

import org.pilot.PilotUtil;
import org.pilot.State;

import java.lang.reflect.Field;

/** Reads and writes of fields by reflection: a run uses the shadow of the field. */
public final class PilotReflection {
    private PilotReflection() {
    }

    public static Object get(Field f, Object o) throws IllegalAccessException {
        Object v = f.get(o); // also checks the access
        return PilotUtil.isDryRun() ? State.read(f, o, v) : v;
    }

    public static void set(Field f, Object o, Object v) throws IllegalAccessException {
        if (PilotUtil.isDryRun()) {
            f.get(o);
            if (State.write(f, o, v)) {
                return;
            }
        }
        f.set(o, v);
    }

    public static int getInt(Field f, Object o) throws IllegalAccessException {
        return PilotUtil.isDryRun() ? ((Number) get(f, o)).intValue() : f.getInt(o);
    }

    public static long getLong(Field f, Object o) throws IllegalAccessException {
        return PilotUtil.isDryRun() ? ((Number) get(f, o)).longValue() : f.getLong(o);
    }

    public static double getDouble(Field f, Object o) throws IllegalAccessException {
        return PilotUtil.isDryRun() ? ((Number) get(f, o)).doubleValue() : f.getDouble(o);
    }

    public static float getFloat(Field f, Object o) throws IllegalAccessException {
        return PilotUtil.isDryRun() ? ((Number) get(f, o)).floatValue() : f.getFloat(o);
    }

    public static boolean getBoolean(Field f, Object o) throws IllegalAccessException {
        return PilotUtil.isDryRun() ? (Boolean) get(f, o) : f.getBoolean(o);
    }

    public static void setInt(Field f, Object o, int v) throws IllegalAccessException {
        if (PilotUtil.isDryRun()) {
            set(f, o, v);
        } else {
            f.setInt(o, v);
        }
    }

    public static void setLong(Field f, Object o, long v) throws IllegalAccessException {
        if (PilotUtil.isDryRun()) {
            set(f, o, v);
        } else {
            f.setLong(o, v);
        }
    }

    public static void setDouble(Field f, Object o, double v) throws IllegalAccessException {
        if (PilotUtil.isDryRun()) {
            set(f, o, v);
        } else {
            f.setDouble(o, v);
        }
    }

    public static void setFloat(Field f, Object o, float v) throws IllegalAccessException {
        if (PilotUtil.isDryRun()) {
            set(f, o, v);
        } else {
            f.setFloat(o, v);
        }
    }

    public static void setBoolean(Field f, Object o, boolean v) throws IllegalAccessException {
        if (PilotUtil.isDryRun()) {
            set(f, o, v);
        } else {
            f.setBoolean(o, v);
        }
    }
}
