package org.pilot;

/** The entry point of a pilot run: a call of the recovery code. */
@FunctionalInterface
public interface EntryPoint {
    void run() throws Exception;
}
