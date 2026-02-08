package com.y0data.worker.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Collection-level locking for concurrency control Prevents race conditions in
 * multi-threaded writes
 */
public class LockManager {

    private static final Logger log = LoggerFactory.getLogger(LockManager.class);

    // Global lock map: collectionPath -> lock
    private static final ConcurrentHashMap<String, ReentrantReadWriteLock> locks = new ConcurrentHashMap<>();

    /**
     * Get or create lock for collection
     */
    private static ReentrantReadWriteLock getLock(String collectionPath) {
        return locks.computeIfAbsent(collectionPath, k -> new ReentrantReadWriteLock());
    }

    /**
     * ✅ Acquire write lock (for INSERT, UPDATE, DELETE)
     */
    public static void acquireWriteLock(String collectionPath) {
        ReentrantReadWriteLock lock = getLock(collectionPath);
        lock.writeLock().lock();
        log.debug("LOCK: Write lock acquired for {}", collectionPath);
    }

    /**
     * ✅ Release write lock
     */
    public static void releaseWriteLock(String collectionPath) {
        ReentrantReadWriteLock lock = getLock(collectionPath);
        lock.writeLock().unlock();
        log.debug("LOCK: Write lock released for {}", collectionPath);
    }

    /**
     * ✅ Acquire read lock (for FIND, FIND_ONE)
     */
    public static void acquireReadLock(String collectionPath) {
        ReentrantReadWriteLock lock = getLock(collectionPath);
        lock.readLock().lock();
        log.debug("LOCK: Read lock acquired for {}", collectionPath);
    }

    /**
     * ✅ Release read lock
     */
    public static void releaseReadLock(String collectionPath) {
        ReentrantReadWriteLock lock = getLock(collectionPath);
        lock.readLock().unlock();
        log.debug("LOCK: Read lock released for {}", collectionPath);
    }

    /**
     * Execute with write lock
     */
    public static <T> T withWriteLock(String collectionPath, ThrowingSupplier<T> action) throws Exception {
        acquireWriteLock(collectionPath);
        try {
            return action.get();
        } finally {
            releaseWriteLock(collectionPath);
        }
    }

    /**
     * Execute with read lock
     */
    public static <T> T withReadLock(String collectionPath, ThrowingSupplier<T> action) throws Exception {
        acquireReadLock(collectionPath);
        try {
            return action.get();
        } finally {
            releaseReadLock(collectionPath);
        }
    }

    @FunctionalInterface
    public interface ThrowingSupplier<T> {

        T get() throws Exception;
    }
}
