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
package org.apache.asterix.external.util.aws;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import org.apache.asterix.common.exceptions.CompilationException;
import org.apache.hyracks.api.util.CleanupUtils;
import org.apache.hyracks.util.LogRedactionUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.InstanceProfileCredentialsProvider;
import software.amazon.awssdk.identity.spi.AwsCredentialsIdentity;
import software.amazon.awssdk.identity.spi.ResolveIdentityRequest;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider;

/**
 * Credentials providers shared across AWS clients, so that clients do not each fetch their own credentials.
 * <p>
 * Every provider caches the credentials it fetched and refreshes them before they expire, but only for its own
 * lifetime. A provider built per client therefore fetches on the client's first request: one instance metadata
 * (IMDS) call per client for an instance profile, plus one STS AssumeRole call per client for a role. A scan builds a
 * client per reader, so a burst of queries became a burst of credential calls, enough to be throttled.
 * <p>
 * The instance profile is the node's own identity, so one provider serves the whole JVM. An assumed role is cached
 * per owner (the link, as {@link org.apache.asterix.common.external.IExternalStatsTracker#resolveName} names it) and
 * per fingerprint of every setting that shapes its credentials, secrets included. A link whose settings change gets a
 * new entry, and the old one is closed once no client holds it and it has been idle for {@link #idleTimeout}.
 * <p>
 * Clients are handed providers that ignore {@code close()}: closing a client must not close a provider other clients
 * still use.
 * <p>
 * The cache can be turned off ({@link #isEnabled}): every client then builds its own providers and closes them with
 * itself, as before the cache existed. Entries cached before stay until they are idle.
 */
public final class AwsCredentialsCache {

    private static final Logger LOGGER = LogManager.getLogger();
    private static final Duration DEFAULT_IDLE_TIMEOUT = Duration.ofMinutes(15);
    private static final Duration SWEEP_INTERVAL = Duration.ofMinutes(1);

    private static final Object INSTANCE_PROFILE_LOCK = new Object();
    private static volatile InstanceProfileCredentialsProvider instanceProfile;

    private static final Map<String, AssumedRole> ROLES = new ConcurrentHashMap<>();
    private static final Object SWEEPER_LOCK = new Object();
    private static ScheduledExecutorService sweeper;
    private static volatile Duration idleTimeout = DEFAULT_IDLE_TIMEOUT;
    private static final BooleanSupplier ALWAYS_ENABLED = () -> true;
    private static volatile BooleanSupplier enabled = ALWAYS_ENABLED;

    private AwsCredentialsCache() {
        throw new AssertionError("do not instantiate");
    }

    /**
     * Builds the STS client and AssumeRole provider of a cache entry. Called at most once per entry.
     */
    @FunctionalInterface
    public interface AssumedRoleFactory {
        AssumedRole create() throws CompilationException;
    }

    /**
     * Sets where the cache reads whether it is on. It is read each time a client's credentials are built, so a change
     * applies to the clients built after it. On until this is called.
     *
     * @param enabled whether the cache is on, such as a configuration option
     */
    public static void setEnabled(BooleanSupplier enabled) {
        AwsCredentialsCache.enabled = Objects.requireNonNull(enabled);
    }

    /**
     * @return whether clients share their credentials; when not, each client builds its own providers
     */
    public static boolean isEnabled() {
        return enabled.getAsBoolean();
    }

    /**
     * @return the JVM-wide instance profile provider, wrapped so that closing a client does not close it
     */
    public static AwsCredentialsProvider instanceProfile() {
        InstanceProfileCredentialsProvider provider = instanceProfile;
        if (provider == null) {
            synchronized (INSTANCE_PROFILE_LOCK) {
                provider = instanceProfile;
                if (provider == null) {
                    provider = InstanceProfileCredentialsProvider.create();
                    instanceProfile = provider;
                }
            }
        }
        return new SharedCredentialsProvider(provider);
    }

    /**
     * Returns the entry for {@code key}, creating it with {@code factory} if there is none, and holds it until the
     * returned lease is released.
     *
     * @param key the entry's key, from {@link #key}
     * @param factory builds the entry on a miss
     * @return a lease on the entry; release it when the client using it is closed
     * @throws CompilationException if the factory fails; nothing is cached then
     */
    public static Lease acquire(String key, AssumedRoleFactory factory) throws CompilationException {
        startSweeper();
        while (true) {
            AssumedRole role;
            try {
                // built under the map's lock, so the readers of a scan that miss together build one STS client
                role = ROLES.computeIfAbsent(key, k -> {
                    try {
                        return factory.create();
                    } catch (CompilationException e) {
                        throw new FactoryException(e);
                    }
                });
            } catch (FactoryException e) {
                throw e.getCause();
            }
            if (role.retain()) {
                return new Lease(role);
            }
            // the sweeper closed the entry between the lookup and the retain; drop it and build a new one
            ROLES.remove(key, role);
        }
    }

    private static final class FactoryException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        private FactoryException(CompilationException cause) {
            super(cause);
        }

        @Override
        public synchronized CompilationException getCause() {
            return (CompilationException) super.getCause();
        }
    }

    /**
     * Builds a cache key from the owner's name and a SHA-256 fingerprint of the given values. The values themselves,
     * secrets included, are not kept: a changed secret yields a different key.
     *
     * @param owner the owner of the credentials, such as the link's name; may be {@code null}
     * @param values every value that shapes the credentials
     * @return the key
     */
    public static String key(String owner, String... values) {
        MessageDigest digest = sha256();
        for (String value : values) {
            if (value == null) {
                digest.update((byte) 0);
            } else {
                byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
                digest.update((byte) 1);
                digest.update(Integer.toString(bytes.length).getBytes(StandardCharsets.US_ASCII));
                digest.update((byte) ':');
                digest.update(bytes);
            }
        }
        return (owner == null ? "" : owner) + '#' + HexFormat.of().formatHex(digest.digest());
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * Closes and drops every entry that no client holds and that has been idle for at least the idle timeout.
     */
    static void evictIdle() {
        long now = System.nanoTime();
        long timeoutNanos = idleTimeout.toNanos();
        List<AssumedRole> evicted = new ArrayList<>();
        for (Map.Entry<String, AssumedRole> entry : ROLES.entrySet()) {
            AssumedRole role = entry.getValue();
            if (role.closeIfIdle(now, timeoutNanos)) {
                ROLES.remove(entry.getKey(), role);
                evicted.add(role);
            }
        }
        if (!evicted.isEmpty() && LOGGER.isDebugEnabled()) {
            LOGGER.debug("closed {} idle AWS AssumeRole credentials provider(s)", evicted.size());
        }
    }

    private static void startSweeper() {
        synchronized (SWEEPER_LOCK) {
            if (sweeper == null) {
                sweeper = Executors.newSingleThreadScheduledExecutor(r -> {
                    Thread thread = new Thread(r, "aws-credentials-cache-sweeper");
                    thread.setDaemon(true);
                    return thread;
                });
                long interval = SWEEP_INTERVAL.toMillis();
                sweeper.scheduleWithFixedDelay(AwsCredentialsCache::sweep, interval, interval, TimeUnit.MILLISECONDS);
            }
        }
    }

    private static void sweep() {
        try {
            evictIdle();
        } catch (Throwable th) {
            // a throw would cancel the schedule, and idle entries would keep refreshing for good
            LOGGER.warn("failed to evict idle AWS credentials providers", th);
        }
    }

    /**
     * @return the number of cached AssumeRole entries
     */
    static int size() {
        return ROLES.size();
    }

    static void setIdleTimeout(Duration timeout) {
        idleTimeout = timeout;
    }

    /**
     * Closes every entry and the instance profile provider, and restores the default idle timeout and turns the cache
     * on. For tests: clients still holding a lease keep a closed provider.
     */
    static void reset() {
        for (AssumedRole role : ROLES.values()) {
            role.close();
        }
        ROLES.clear();
        synchronized (INSTANCE_PROFILE_LOCK) {
            CleanupUtils.close(instanceProfile, null);
            instanceProfile = null;
        }
        idleTimeout = DEFAULT_IDLE_TIMEOUT;
        enabled = ALWAYS_ENABLED;
    }

    /**
     * An AssumeRole provider and the STS client it calls, shared by every client of one cache entry.
     */
    public static final class AssumedRole {
        private final StsClient stsClient;
        private final StsAssumeRoleCredentialsProvider provider;
        private final String roleArn;
        private final KeepUnexpiredCredentials sharedCredentials;
        private int holders;
        private long idleSince = System.nanoTime();
        private boolean closed;

        public AssumedRole(StsClient stsClient, StsAssumeRoleCredentialsProvider provider, String roleArn) {
            this.stsClient = stsClient;
            this.provider = provider;
            this.roleArn = roleArn;
            sharedCredentials = new KeepUnexpiredCredentials(provider, roleArn);
        }

        StsClient stsClient() {
            return stsClient;
        }

        StsAssumeRoleCredentialsProvider provider() {
            return provider;
        }

        private synchronized boolean retain() {
            if (closed) {
                return false;
            }
            holders++;
            return true;
        }

        private synchronized void release() {
            if (--holders == 0) {
                idleSince = System.nanoTime();
            }
        }

        private synchronized boolean closeIfIdle(long now, long timeoutNanos) {
            if (closed || holders > 0 || now - idleSince < timeoutNanos) {
                return false;
            }
            closeResources();
            return true;
        }

        private synchronized void close() {
            if (!closed) {
                closeResources();
            }
        }

        private void closeResources() {
            closed = true;
            LOGGER.debug("closing AssumeRole credentials provider for role {}", LogRedactionUtil.userData(roleArn));
            CleanupUtils.nonThrowingClose(null, provider, stsClient);
        }
    }

    /**
     * A hold on a cache entry, released once by {@link AwsUtils#closeClients}.
     */
    public static final class Lease {
        private final AssumedRole role;
        private final AwsCredentialsProvider provider;
        private final AtomicBoolean released = new AtomicBoolean();

        private Lease(AssumedRole role) {
            this.role = role;
            this.provider = new SharedCredentialsProvider(role.sharedCredentials);
        }

        public AwsCredentialsProvider provider() {
            return provider;
        }

        public void release() {
            if (released.compareAndSet(false, true)) {
                role.release();
            }
        }
    }

    /**
     * The SDK holds a refused refresh (e.g. AccessDenied) for a few seconds and fails every caller with it, while one
     * provider now serves every client of a link. So a refused refresh keeps serving the credentials it replaces
     * until they expire, as a provider of its own would have; a client that finds them expired invalidates them.
     */
    private static final class KeepUnexpiredCredentials implements AwsCredentialsProvider {
        private final AwsCredentialsProvider delegate;
        private final String roleArn;
        private volatile AwsCredentials lastResolved;

        private KeepUnexpiredCredentials(AwsCredentialsProvider delegate, String roleArn) {
            this.delegate = delegate;
            this.roleArn = roleArn;
        }

        @Override
        public AwsCredentials resolveCredentials() {
            try {
                AwsCredentials credentials = delegate.resolveCredentials();
                lastResolved = credentials;
                return credentials;
            } catch (RuntimeException e) {
                AwsCredentials last = lastResolved;
                if (last == null || last.expirationTime().map(Instant.now()::isAfter).orElse(true)) {
                    throw e;
                }
                LOGGER.debug("refreshing credentials of role {} failed, using them until {}",
                        LogRedactionUtil.userData(roleArn), last.expirationTime().get(), e);
                return last;
            }
        }

        @Override
        public CompletableFuture<AwsCredentialsIdentity> resolveIdentity(ResolveIdentityRequest request) {
            try {
                return CompletableFuture.completedFuture(resolveCredentials());
            } catch (RuntimeException e) {
                return CompletableFuture.failedFuture(e);
            }
        }

        @Override
        public CompletableFuture<Void> invalidate(AwsCredentialsIdentity identity) {
            lastResolved = null;
            return delegate.invalidate(identity);
        }

        @Override
        public String toString() {
            return "KeepUnexpired(" + delegate + ")";
        }
    }

    /**
     * Forwards to a shared provider and is not closeable, so a client that closes the providers it was given leaves
     * the shared one open. {@link #invalidate} is forwarded too: the SDK calls it when a service rejects the credentials
     * as expired, so that the provider fetches new ones.
     */
    private static final class SharedCredentialsProvider implements AwsCredentialsProvider {
        private final AwsCredentialsProvider delegate;

        private SharedCredentialsProvider(AwsCredentialsProvider delegate) {
            this.delegate = delegate;
        }

        @Override
        public AwsCredentials resolveCredentials() {
            return delegate.resolveCredentials();
        }

        @Override
        public CompletableFuture<AwsCredentialsIdentity> resolveIdentity(ResolveIdentityRequest request) {
            return delegate.resolveIdentity(request);
        }

        @Override
        public CompletableFuture<Void> invalidate(AwsCredentialsIdentity identity) {
            return delegate.invalidate(identity);
        }

        @Override
        public String toString() {
            return "Shared(" + delegate + ")";
        }
    }
}
