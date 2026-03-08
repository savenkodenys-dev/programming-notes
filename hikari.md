# HikariCP

## Overview

HikariCP is a high-performance JDBC connection pool for Java. It is known for its speed, simplicity, and small footprint. HikariCP is the default connection pool in Spring Boot 2+ and is widely regarded as the fastest connection pool available for the JVM.

## Key Features

- **Extremely fast** — optimized bytecode-level engineering, lock-free collections, and micro-optimizations
- **Lightweight** — ~130KB JAR with minimal dependencies
- **Reliable** — battle-tested in production at scale
- **Self-healing** — automatically recovers from connection failures

## How It Works

HikariCP maintains a pool of reusable JDBC connections. When application code requests a connection, HikariCP provides one from the pool instead of creating a new one. When the connection is closed (returned), it goes back to the pool for reuse.

### Pool Startup

When a HikariCP pool is created:

1. It eagerly creates `minimumIdle` connections (or attempts to, up to `initializationFailTimeout`).
2. By default, `minimumIdle` equals `maximumPoolSize` (which is **10**), so the pool starts with **10 connections** out of the box.
3. If initial connections fail and `initializationFailTimeout` > 0 (default is `1` ms), pool creation throws an exception.

| Scenario | Initial connections |
|---|---|
| Defaults (`maximumPoolSize=10`, `minimumIdle` not set) | 10 |
| `maximumPoolSize=20`, `minimumIdle=5` | 5 |
| `maximumPoolSize=20`, `minimumIdle=20` | 20 |
| `initializationFailTimeout=0` or `-1` | Pool starts even if no connections can be made; fills lazily |

### After Startup

- If `minimumIdle` < `maximumPoolSize`, the pool grows on demand (up to `maximumPoolSize`) and shrinks back to `minimumIdle` after connections sit idle for `idleTimeout`.
- If `minimumIdle` == `maximumPoolSize` (default), the pool is **fixed-size** — connections are never removed due to idling, only replaced when they exceed `maxLifetime`.

HikariCP recommends keeping `minimumIdle` equal to `maximumPoolSize` (fixed-size pool) for best performance, as it avoids the overhead of creating/destroying connections dynamically.

### Pool Exhaustion

When all connections are in use and a new one is requested:

1. The requesting thread is **blocked** and placed in a wait queue.
2. HikariCP waits up to `connectionTimeout` (default **30000 ms / 30 seconds**) for a connection to become available.
3. During this wait, if another thread returns a connection to the pool, the waiting thread receives it immediately.
4. If no connection becomes available within `connectionTimeout`, HikariCP throws a `SQLTransientConnectionException`:

```
HikariPool-1 - Connection is not available, request timed out after 30000ms.
```

This exception signals that the pool is overloaded. Common causes:
- Long-running queries or transactions holding connections too long
- Connection leaks — application code that borrows a connection but never closes it
- Pool size too small for the concurrent workload
- Application-level deadlocks where threads hold one connection and wait for another

**Wait queue limit:** HikariCP does **not** limit the number of threads waiting for a connection. Any number of threads can block in the queue simultaneously. The queue is self-draining only through `connectionTimeout` — each thread gives up after that period. The real concurrency constraint comes from outside HikariCP: JVM thread limits, OS limits, and available memory for thread stacks. To protect against excessive queuing, limit concurrency at a higher level — via servlet thread pool size (e.g., Tomcat `maxThreads`), executor service bounds, or application-level rate limiting.

### Failover Recovery

HikariCP **can recover** from database unavailability regardless of how long the outage lasts. There is no timeout after which recovery becomes impossible.

**During database unavailability:**

1. **Existing connections** — as they are used or validated, they fail and are evicted from the pool. Eventually the pool drains to 0 connections.
2. **New requests** — threads wait up to `connectionTimeout`, then get `SQLTransientConnectionException`. Every request during the outage fails.
3. **Connection creation attempts** — HikariCP continues trying to create new connections in the background. Each attempt fails, but HikariCP **does not stop trying**.

**After database comes back:**

1. HikariCP's housekeeping task (every 30 seconds) detects that idle connections are below `minimumIdle` and attempts to create new ones. Since the database is now available, these succeed.
2. Incoming requests that trigger on-demand connection creation also succeed.
3. The pool fills back up to `minimumIdle` (or `maximumPoolSize` in a fixed-size pool).

**Key properties affecting recovery:**

| Property | Role in recovery |
|---|---|
| `connectionTimeout` | How long each request waits during outage before failing |
| `initializationFailTimeout` | Only affects **initial** pool startup, not runtime recovery |
| `keepaliveTime` | If set, detects dead connections faster during outage |
| `maxLifetime` | Connections that survived the outage but exceeded max lifetime are replaced |

**Important details:**

- **No "give up" threshold** — HikariCP will attempt recovery indefinitely. Even after hours of downtime, it will reconnect when the database comes back.
- **Pool is never destroyed** — the `HikariDataSource` object remains valid. No application restart is needed.
- **Connection validation** — when a connection is borrowed, HikariCP validates it (via JDBC4 `isValid()` or `connectionTestQuery`). Stale connections from before the outage are detected and discarded, not handed to the application.

### Pool Growing

When `minimumIdle` < `maximumPoolSize`, HikariCP creates new connections through two mechanisms:

1. **On-demand (request-driven)** — when a thread requests a connection and no idle connections are available, HikariCP signals the pool to add a new connection. The addition is handled asynchronously by a separate "pool addition" thread, not by the requesting thread itself. The requesting thread waits (up to `connectionTimeout`) for the new connection to appear.
2. **Housekeeping task (background)** — a scheduled task runs every 30 seconds and checks if the number of idle connections has dropped below `minimumIdle`. If so, it triggers creation of new connections to fill back up to `minimumIdle`.

The key trigger is: **idle count drops to zero (or below `minimumIdle`)**. HikariCP doesn't wait until all connections are exhausted to start growing — it reacts as soon as idle connections run low.

Example with `maximumPoolSize=10` and `minimumIdle=3`:

| Event | Total | Active | Idle | HikariCP action |
|---|---|---|---|---|
| Startup | 3 | 0 | 3 | Created `minimumIdle` connections |
| 2 requests arrive | 3 | 2 | 1 | Idle dropped below `minimumIdle`, triggers creation of 2 more |
| Connections created | 5 | 2 | 3 | Idle back to `minimumIdle` |
| Burst: 5 more requests | 7 | 7 | 0 | All idle used, triggers more creation |
| Connections created | 10 | 7 | 3 | Idle restored, pool at max |
| 4 more requests, all busy | 10 | 10 | 0 | At `maximumPoolSize`, cannot grow — threads wait in queue |

### Pool Shrinking

When `minimumIdle` < `maximumPoolSize`, the pool dynamically grows and shrinks:

1. **Growing** — when all idle connections are in use and a new request arrives, HikariCP creates a new connection (up to `maximumPoolSize`).
2. **Shrinking** — a background housekeeping task runs every 30 seconds and checks idle connections. If a connection has been idle longer than `idleTimeout` (default **600000 ms / 10 minutes**) and the total idle count exceeds `minimumIdle`, the connection is evicted and closed.
3. The pool will **never** shrink below `minimumIdle` idle connections — only excess idle connections above that threshold are candidates for eviction.

Example with `maximumPoolSize=20` and `minimumIdle=5`:

| State | Total | Active | Idle | What happens |
|---|---|---|---|---|
| Low load | 5 | 0 | 5 | Pool stays at `minimumIdle` |
| Burst of requests | 20 | 20 | 0 | Pool grew to `maximumPoolSize` |
| Load drops, connections returned | 20 | 2 | 18 | 13 excess idle connections above `minimumIdle` |
| After `idleTimeout` passes | 7 | 2 | 5 | Excess idle connections evicted, pool shrank back |

### Connection Lifecycle

1. **Idle** — connection is in the pool, waiting to be borrowed
2. **In-use** — connection is borrowed by application code
3. **Evicted** — connection is removed due to max lifetime, idle timeout, or failure
4. **Retired** — connection is marked for removal after current use completes

## Configuration

### All Properties

| Property | Default | Description |
|---|---|---|
| **Essential (DataSource)** | | |
| `dataSourceClassName` | none | JDBC DataSource class name (preferred over `jdbcUrl` for driver-based config) |
| `jdbcUrl` | none | JDBC connection URL (required if `dataSourceClassName` is not set) |
| `username` | none | Database username |
| `password` | none | Database password |
| **Pool Sizing** | | |
| `maximumPoolSize` | 10 | Maximum number of connections in the pool (active + idle) |
| `minimumIdle` | same as `maximumPoolSize` | Minimum number of idle connections maintained in the pool |
| **Timeouts** | | |
| `connectionTimeout` | 30000 ms (30 sec) | Maximum time to wait for a connection from the pool |
| `idleTimeout` | 600000 ms (10 min) | Maximum time a connection can sit idle before being removed. Only applies when `minimumIdle` < `maximumPoolSize` |
| `maxLifetime` | 1800000 ms (30 min) | Maximum lifetime of a connection in the pool. Should be set several minutes less than the database-imposed connection time limit |
| `validationTimeout` | 5000 ms (5 sec) | Maximum time to wait for a connection alive check (must be less than `connectionTimeout`) |
| `keepaliveTime` | 0 (disabled) | Interval for keepalive pings to prevent connections from being timed out by the database or network. Must be less than `maxLifetime` |
| `initializationFailTimeout` | 1 | Time in ms the pool will wait for initial connectivity. If ≤0, pool start won't fail on inability to connect |
| **Connection Validation** | | |
| `connectionTestQuery` | none | Legacy alive test query for non-JDBC4 drivers (e.g., `SELECT 1`). Not recommended for JDBC4+ drivers |
| `connectionInitSql` | none | SQL statement executed after a new connection is created, before adding it to the pool |
| **Pool Behavior** | | |
| `poolName` | auto-generated | User-defined name for the connection pool (appears in logging and JMX) |
| `catalog` | driver default | Default catalog for connections |
| `schema` | driver default | Default schema for connections |
| `autoCommit` | true | Default auto-commit behavior for connections |
| `readOnly` | false | Whether connections are read-only by default |
| `transactionIsolation` | driver default | Default transaction isolation level (e.g., `TRANSACTION_READ_COMMITTED`) |
| `isolateInternalQueries` | false | Whether internal pool queries (alive checks) are isolated in their own transaction |
| `allowPoolSuspension` | false | Whether the pool can be suspended and resumed via JMX |
| **Leak Detection** | | |
| `leakDetectionThreshold` | 0 (disabled) | Time in ms a connection can be out of the pool before a leak warning is logged. Minimum value is 2000 ms |
| **DataSource Properties** | | |
| `dataSource` | none | Directly set a `DataSource` instance to be wrapped by the pool |
| `dataSourceProperties` | none | Properties to be set on the underlying DataSource via setter methods (e.g., `cachePrepStmts`, `prepStmtCacheSize`) |
| `driverClassName` | none | JDBC driver class name (HikariCP auto-detects from `jdbcUrl` in most cases) |
| **Metrics and Monitoring** | | |
| `metricRegistry` | none | Dropwizard `MetricRegistry` instance for metrics reporting |
| `healthCheckRegistry` | none | Dropwizard `HealthCheckRegistry` instance for health checks |
| `metricsTrackerFactory` | none | Custom metrics tracker factory (e.g., `MicrometerMetricsTrackerFactory`) |
| `registerMbeans` | false | Whether HikariCP registers JMX MBeans for pool monitoring |
| **Threading** | | |
| `threadFactory` | none | Custom `ThreadFactory` for creating pool threads |
| `scheduledExecutor` | none | Custom `ScheduledExecutorService` for housekeeping tasks |

### Pool Sizing

The recommended formula for `maximumPoolSize`:

```
connections = (core_count * 2) + effective_spindle_count
```

For most applications with SSDs, a pool of **10–20 connections** is sufficient. Over-provisioning connections is counterproductive — it increases context switching and lock contention on the database side.

## Spring Boot Configuration

HikariCP is the default pool in Spring Boot 2+. Configure via `application.yml`:

```yaml
spring:
  datasource:
    url: jdbc:postgresql://localhost:5432/mydb
    username: user
    password: secret
    hikari:
      maximum-pool-size: 15
      minimum-idle: 5
      connection-timeout: 30000
      idle-timeout: 600000
      max-lifetime: 1800000
      pool-name: MyAppPool
```

## Programmatic Configuration

```java
HikariConfig config = new HikariConfig();
config.setJdbcUrl("jdbc:postgresql://localhost:5432/mydb");
config.setUsername("user");
config.setPassword("secret");
config.setMaximumPoolSize(15);
config.setMinimumIdle(5);
config.setConnectionTimeout(30000);
config.setIdleTimeout(600000);
config.setMaxLifetime(1800000);
config.setPoolName("MyAppPool");

HikariDataSource dataSource = new HikariDataSource(config);
```

## Connection Validation

HikariCP validates connections before handing them to the application:

- **`connectionTestQuery`** — legacy validation query (e.g., `SELECT 1`). Not recommended for JDBC4+ drivers.
- **JDBC4 `isValid()`** — preferred method, used automatically with JDBC4-compliant drivers. Faster and does not consume a database round-trip in many implementations.

## Monitoring

### JMX

HikariCP exposes pool metrics via JMX by default. Enable with:

```yaml
spring:
  datasource:
    hikari:
      register-mbeans: true
```

### Metrics Integration

HikariCP supports pluggable metrics trackers:

- **Micrometer** — `config.setMetricsTrackerFactory(new MicrometerMetricsTrackerFactory(meterRegistry))`
- **Prometheus** — via Micrometer's Prometheus registry
- **Dropwizard Metrics** — `config.setMetricRegistry(metricRegistry)`

Key metrics exposed:

| Metric | Description |
|---|---|
| `hikaricp.connections.active` | Currently borrowed connections |
| `hikaricp.connections.idle` | Idle connections in the pool |
| `hikaricp.connections.total` | Total connections (active + idle) |
| `hikaricp.connections.pending` | Threads waiting for a connection |
| `hikaricp.connections.timeout` | Connection timeout count |
| `hikaricp.connections.creation` | Connection creation time |
| `hikaricp.connections.usage` | Connection usage time (borrow to return) |

## Common Issues and Tuning

### Connection Leak Detection

Enable leak detection to identify unclosed connections:

```yaml
spring:
  datasource:
    hikari:
      leak-detection-threshold: 60000  # log warning if connection is held > 60s
```

When a leak is detected, it means a connection was **borrowed from the pool but not returned (closed) within the threshold time**. HikariCP logs a warning with a full stack trace showing where the connection was borrowed:

```
ProxyLeakTask - Connection leak detection triggered for connection com.mysql.jdbc.JDBC4Connection@abc123,
stack trace follows
java.lang.Exception: Apparent connection leak detected
    at com.zaxxer.hikari.HikariDataSource.getConnection(HikariDataSource.java:128)
    at com.example.MyService.doSomething(MyService.java:42)
    ...
```

**What leak detection does NOT do:**

- It does **not** close or reclaim the leaked connection — the connection remains with the borrowing thread.
- It does **not** throw an exception — it's only a log warning.
- It does **not** evict the connection from the pool.

**True leak vs false positive:**

- **True leak** — application code forgot to call `connection.close()` (or missed try-with-resources). The connection is permanently lost from the pool until `maxLifetime` expires or the GC collects it. If the same stack trace appears repeatedly and pool exhaustion follows — it's a true leak. Fix the code to properly close connections.
- **False positive (slow query)** — the connection is still in use legitimately, just taking longer than the threshold. A long-running report or batch operation may trigger the warning even though there's no actual leak. In this case, increase `leakDetectionThreshold` or ignore the warning.

**Impact of true leaks:**

Over time, leaked connections accumulate and the pool shrinks effectively. Eventually the pool is exhausted and requests start timing out with `SQLTransientConnectionException`. The leaked connections are only recovered when:
- `maxLifetime` is reached and HikariCP retires them (but only if the underlying connection is eventually closed or GC'd)
- The JVM garbage collector finalizes the connection object
- The database server closes the connection from its side

### maxLifetime Behavior

Set `maxLifetime` to a few minutes **less** than the database's connection timeout to avoid the pool handing out connections that the database is about to close.

**When `maxLifetime` expires for an idle connection:**

HikariCP evicts it immediately. A small random jitter (up to 2.5%) is applied to each connection's lifetime so that not all connections expire at the same time, avoiding a "thundering herd" of reconnections.

**When `maxLifetime` expires for an in-use connection:**

1. HikariCP **does not** close it immediately — it marks the connection as **"retired"**.
2. The connection continues to serve the current operation without interruption.
3. When the application code finally calls `close()` (returns the connection), HikariCP **discards** it instead of returning it to the pool, and creates a new one.

**HikariCP waits indefinitely.** There is no timeout for in-use connections exceeding `maxLifetime`. HikariCP will never forcibly close an active connection. A true connection leak (code that never calls `close()`) combined with `maxLifetime` expiration will **not** self-heal — the connection is stuck as "retired but in-use" indefinitely. Only these external events can recover it:
- The database server kills the connection from its side
- The GC finalizes the connection object
- The JVM shuts down

This is why `leakDetectionThreshold` is important — it's your only warning that connections are being held too long or leaked.

### Pool Exhaustion

Symptoms: `SQLTransientConnectionException: Connection is not available, request timed out after Xms`

Causes:
- Long-running queries holding connections
- Connection leaks (missing `close()` calls)
- Pool size too small for the workload
- Deadlocks in application code holding multiple connections

## Comparison with Other Pools

| Feature | HikariCP | Tomcat DBCP | C3P0 | DBCP2 |
|---|---|---|---|---|
| Speed | Fastest | Moderate | Slow | Moderate |
| Size | ~130KB | ~170KB | ~650KB | ~200KB |
| Maintained | Active | Active | Rarely | Active |
| Spring Boot default | Yes (2+) | No | No | No |
