package org.pilot;

import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Concurrent map keyed by object identity that does not keep its keys alive. */
public final class WeakIdentityMap<K, V> {
    private static final class Key extends WeakReference<Object> {
        private final int hash;

        Key(Object o, ReferenceQueue<Object> q) {
            super(o, q);
            hash = System.identityHashCode(o);
        }

        @Override
        public int hashCode() {
            return hash;
        }

        @Override
        public boolean equals(Object other) {
            if (this == other) {
                return true;
            }
            Object mine = get();
            return mine != null && other instanceof Key && ((Key) other).get() == mine;
        }
    }

    private final ConcurrentHashMap<Key, V> map = new ConcurrentHashMap<>();
    private final ReferenceQueue<Object> collected = new ReferenceQueue<>();

    public V get(K k) {
        return map.isEmpty() ? null : map.get(new Key(k, null));
    }

    public V computeIfAbsent(K k, Supplier<V> value) {
        V v = get(k);
        if (v != null) {
            return v;
        }
        expunge();
        return map.computeIfAbsent(new Key(k, collected), x -> value.get());
    }

    public V put(K k, V v) {
        expunge();
        return map.put(new Key(k, collected), v);
    }

    public V remove(K k) {
        return map.remove(new Key(k, null));
    }

    /** Calls the action for the keys that are still alive. */
    public void forEachKey(Consumer<Object> action) {
        for (Key k : map.keySet()) {
            Object o = k.get();
            if (o != null) {
                action.accept(o);
            }
        }
    }


    private void expunge() {
        for (Object k; (k = collected.poll()) != null; ) {
            map.remove(k);
        }
    }
}
