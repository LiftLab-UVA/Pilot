package org.pilot;

/** Identifies a pilot run. The number is unique in the cluster, and valid on every machine. */
public final class RunId {
    private final int id;

    private RunId(int id) {
        this.id = id;
    }

    public static RunId of(int id) {
        if (id <= 0) {
            throw new IllegalArgumentException("not the id of a pilot run: " + id);
        }
        return new RunId(id);
    }

    public int asInt() {
        return id;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof RunId && ((RunId) o).id == id;
    }

    @Override
    public int hashCode() {
        return id;
    }

    @Override
    public String toString() {
        return String.valueOf(id);
    }
}
