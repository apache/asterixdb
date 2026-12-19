/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.hyracks.api.util;

import java.io.InterruptedIOException;
import java.nio.channels.ClosedByInterruptException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;

import org.apache.hyracks.api.exceptions.ErrorCode;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.exceptions.IFormattedException;
import org.apache.hyracks.util.ThrowingFunction;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.common.util.concurrent.UncheckedExecutionException;

/**
 * @author yingyib
 */
public class ExceptionUtils {
    private static final Logger LOGGER = LogManager.getLogger();

    private ExceptionUtils() {
    }

    /**
     * get a list of possible root causes from a list of all exceptions
     *
     * @param allExceptions
     * @return List of possible root causes
     */
    public static List<Exception> getActualExceptions(List<Exception> allExceptions) {
        List<Exception> exceptions = new ArrayList<>();
        for (Exception exception : allExceptions) {
            if (possibleRootCause(exception)) {
                exceptions.add(exception);
            }
        }
        return exceptions;
    }

    /**
     * Associate a node with a list of exceptions
     *
     * @param exceptions
     * @param nodeId
     */
    public static void setNodeIds(Collection<Exception> exceptions, String nodeId) {
        List<Exception> newExceptions = new ArrayList<>();
        for (Exception e : exceptions) {
            if (e instanceof HyracksDataException) {
                if (((HyracksDataException) e).getNodeId() == null) {
                    newExceptions.add(HyracksDataException.create((HyracksDataException) e, nodeId));
                } else {
                    newExceptions.add(e);
                }
            } else {
                newExceptions.add(HyracksDataException.create(ErrorCode.FAILURE_ON_NODE, e, nodeId));
            }
        }
        exceptions.clear();
        exceptions.addAll(newExceptions);
    }

    private static boolean possibleRootCause(Throwable exception) {
        Throwable cause = exception;
        while ((cause = cause.getCause()) != null) {
            if (cause instanceof java.lang.InterruptedException || cause instanceof InterruptedIOException
                    || cause instanceof java.nio.channels.ClosedChannelException) {
                return false;
            }
        }
        return true;
    }

    /**
     * Suppress the second exception if not null into the first exception if not null.
     * If the suppressed exception is an instance of InterruptedException, the current thread is interrupted.
     *
     * @param first
     *            the root failure
     * @param second
     *            the subsequent failure
     * @return the root exception, or null if both parameters are null
     */
    public static <T extends Throwable> T suppress(T first, T second) {
        if (second instanceof InterruptedException || second instanceof InterruptedIOException) {
            Thread.currentThread().interrupt();
        }
        if (first == null) {
            return second;
        } else if (second == null) {
            return first;
        }
        if (first != second) {
            first.addSuppressed(second);
        }
        return first;
    }

    /**
     * Returns a throwable containing {@code thread} stacktrace
     *
     * @param thread
     * @return The throwable with {@code thread} stacktrace
     */
    public static Throwable fromThreadStack(Thread thread) {
        final Throwable stackThrowable = new Throwable(thread.getName() + " Stack trace");
        stackThrowable.setStackTrace(thread.getStackTrace());
        return stackThrowable;
    }

    public static Throwable getRootCause(Throwable e) {
        if (e == null) {
            return null;
        }
        // slow trails cause at half speed so that a cyclic chain terminates instead of spinning
        Throwable slow = e;
        Throwable current = e;
        Throwable cause = e.getCause();
        boolean advanceSlow = false;
        while (cause != null) {
            current = cause;
            cause = cause.getCause();
            if (advanceSlow) {
                slow = slow.getCause();
            }
            advanceSlow = !advanceSlow;
            if (cause != null && cause == slow) {
                break;
            }
        }
        return current;
    }

    public static boolean causedByInterrupt(Throwable th) {
        return causedByInterrupt(th, false);
    }

    /**
     * Whether a thread was interrupted somewhere in the chain of the given failure: an {@link InterruptedException} or
     * a {@link ClosedByInterruptException} anywhere in its causes. Unlike {@link #causedByInterrupt(Throwable)}, this
     * does not match every {@link InterruptedIOException}: socket read and connect timeouts are subclasses of it, and
     * are not interrupts.
     *
     * @param th the failure
     * @return true if the failure was caused by a thread interrupt
     */
    public static boolean causedByThreadInterrupt(Throwable th) {
        // identity, not equals: a cause chain that loops back on itself must still end
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable cause = th; cause != null && seen.add(cause); cause = cause.getCause()) {
            if (cause instanceof InterruptedException || cause instanceof ClosedByInterruptException) {
                return true;
            }
        }
        return false;
    }

    public static boolean causedByInterrupt(Throwable th, boolean skipInterruptedCheck) {
        if (th instanceof InterruptedException || th instanceof InterruptedIOException) {
            return true;
        }
        boolean isCausedByInterrupt =
                getRootCause(th) instanceof InterruptedException || getRootCause(th) instanceof InterruptedIOException;
        if (!skipInterruptedCheck && isCausedByInterrupt && !Thread.currentThread().isInterrupted()) {
            LOGGER.warn("InterruptedException suppressed and !Thread.currentThread().isInterrupted()", th);
        }
        return isCausedByInterrupt;
    }

    /**
     * Convenience utility method to provide a form of {@link Map#computeIfAbsent(Object, Function)} which allows
     * throwable mapping functions.  Any exceptions thrown by the mapping function is propagated as an instance of
     * {@link HyracksDataException}
     */
    public static <K, V> V computeIfAbsent(Map<K, V> map, K key, ThrowingFunction<K, V> function)
            throws HyracksDataException {
        try {
            return map.computeIfAbsent(key, k -> {
                try {
                    return function.process(k);
                } catch (Exception e) {
                    throw new UncheckedExecutionException(e);
                }
            });
        } catch (UncheckedExecutionException e) {
            throw HyracksDataException.create(e.getCause());
        }
    }

    // Gets the error message for the root cause of a given Throwable instance.
    public static String getErrorMessage(Throwable th) {
        Throwable cause = getRootCause(th);
        return cause.getMessage();
    }

    /**
     * Determines whether supplied exception contains a matching cause in its hierarchy, or is itself a match.
     * <p>
     * The causes are tested nearest-first, then {@code e} itself. The same throwable can be tested twice, as
     * {@code e} is tested at the end even when the walk already reached it by coming round a cyclic hierarchy,
     * so the test should be a pure predicate rather than one that records what it matched.
     */
    public static boolean matchingCause(Throwable e, Predicate<Throwable> test) {
        // walk the causes nearest-first, then test e itself last; slow trails cause at half speed so that a
        // cyclic chain terminates instead of spinning
        Throwable slow = e;
        Throwable cause = e.getCause();
        boolean advanceSlow = false;
        while (cause != null) {
            if (test.test(cause)) {
                return true;
            }
            cause = cause.getCause();
            if (advanceSlow) {
                slow = slow.getCause();
            }
            advanceSlow = !advanceSlow;
            if (cause != null && cause == slow) {
                break;
            }
        }
        return test.test(e);
    }

    /**
     * Unwraps enclosed exceptions until a non-product exception is found, otherwise returns the root production
     * exception
     */
    public static Throwable unwrap(Throwable e) {
        // slow trails cause at half speed so that a cyclic chain terminates instead of spinning
        Throwable slow = e;
        Throwable current = e;
        Throwable cause = e.getCause();
        boolean advanceSlow = false;
        while (cause instanceof IFormattedException) {
            current = cause;
            cause = cause.getCause();
            if (advanceSlow) {
                slow = slow.getCause();
            }
            advanceSlow = !advanceSlow;
            if (cause != null && cause == slow) {
                break;
            }
        }
        return current;
    }

    /**
     * Returns the message of the throwable if of type IFormattedException, otherwise, .toString() is returned
     *
     * @param e throwable
     * @return error message
     */
    public static String getMessageOrToString(Throwable e) {
        return e instanceof IFormattedException ? e.getMessage() : e.toString();
    }

    /**
     * Checks if the error code of the throwable is of the provided type
     *
     * @param throwable throwable with error code
     * @param code error code to match against
     *
     * @return true if error code matches, false otherwise
     */
    public static boolean isErrorCode(HyracksDataException throwable, ErrorCode code) {
        return throwable.getError().isPresent() && throwable.getError().get() == code;
    }

    public static Throwable truncateStackOverflowStack(Throwable ex, int limit) {
        if (ex instanceof StackOverflowError) {
            StackTraceElement[] fullTrace = ex.getStackTrace();
            if (fullTrace.length > limit * 2) {
                StackOverflowError copy = new StackOverflowError(ex.getMessage());
                // keep the cause if there was one
                copy.initCause(ex.getCause());
                StackTraceElement[] trimmedTrace = new StackTraceElement[limit + 1];
                System.arraycopy(fullTrace, 0, trimmedTrace, 0, limit);
                trimmedTrace[limit] = new StackTraceElement("...<truncated " + (fullTrace.length - limit) + " lines>",
                        "..", null, -1);
                copy.setStackTrace(trimmedTrace);
                return copy;
            }
        }
        return ex;
    }

    /**
     * Checks if the specific type T exception is in the causes of the current throwable, and if so returns it,
     * otherwise returns null
     *
     * @param throwable throwable
     * @param targetType exception being targeted
     * @return targetType exception if found, null otherwise
     * @param <T> type of exception being targeted
     */
    public static <T extends Throwable> Optional<T> getCauseOfType(Throwable throwable, Class<T> targetType) {
        if (throwable == null || targetType == null) {
            return Optional.empty();
        }

        Throwable cause = throwable;
        while (cause != null) {
            if (targetType.isInstance(cause)) {
                return Optional.of(targetType.cast(cause));
            }
            cause = cause.getCause();
        }

        return Optional.empty();
    }
}
