# Netflix Hystrix

## Overview

Netflix Hystrix is a latency and fault tolerance library designed to isolate points of access to remote systems, services, and third-party libraries. It stops cascading failures and enables resilience in complex distributed systems where failure is inevitable.

> **Note:** Hystrix is in maintenance mode. Netflix recommends using [Resilience4j](https://github.com/resilience4j/resilience4j) for new projects.

## What Problems Does Hystrix Solve?

1. **Cascading failures** — When one service goes down, it can exhaust threads/resources in calling services, causing them to fail too. Hystrix isolates dependencies so one failing service doesn't take down everything.

2. **Latent dependencies** — A slow remote call can block threads indefinitely. Hystrix adds **timeouts** and **thread pool isolation** so each dependency gets its own limited pool — if it becomes slow, only its pool is exhausted.

3. **Uncontrolled failure propagation** — The **circuit breaker pattern** stops sending requests to a failing service (Open state), gives it time to recover, then tests with a single request (Half-Open) before resuming normal traffic.

4. **No graceful degradation** — **Fallbacks** let you return cached data, defaults, or alternative responses when the primary call fails, times out, or the circuit is open.

5. **Redundant network calls** — **Request caching** deduplicates identical calls within a request scope.

6. **Too many individual network round-trips** — **Request collapsing** batches multiple requests into a single backend call.

## Key Concepts

### Circuit Breaker Pattern

Hystrix implements the circuit breaker pattern with three states:

```
         success           timeout expires
           │              (sleepWindow ms)
           ▼                    │
    ┌──────────┐          ┌──────────┐
    │  CLOSED  │──fail──►│   OPEN   │
    │          │  rate    │          │
    │ requests │  above   │ all reqs │
    │ flow     │ threshold│ rejected │
    └──────────┘          └────┬─────┘
         ▲                     │
         │               ┌────▼─────┐
         │   success     │HALF-OPEN │
         └───────────────│          │
                         │ 1 test   │
              fail──────►│ request  │
              reopens    └──────────┘
```

**CLOSED (normal operation):**

1. All requests execute normally
2. Hystrix tracks success/failure in a **rolling window** (`metrics.rollingStats.timeInMilliseconds`, default: 10s)
3. The window is divided into **buckets** (`metrics.rollingStats.numBuckets`, default: 10 → each bucket = 1s)
4. Two conditions must be met to trip the circuit:
   - Request volume reaches `requestVolumeThreshold` (default: 20) in the rolling window
   - Error percentage exceeds `errorThresholdPercentage` (default: 50%)
5. If both conditions met → circuit **OPENS**

**OPEN (rejecting requests):**

1. All requests are **short-circuited immediately** — `run()` is never called
2. Fallback is triggered for every request
3. A timer starts for `sleepWindowInMilliseconds` (default: 5000ms)
4. After the sleep window expires → circuit transitions to **HALF-OPEN**

**HALF-OPEN (testing recovery):**

1. A **single test request** is allowed through to execute
2. If it **succeeds** → circuit **CLOSES**, counters reset, normal traffic resumes
3. If it **fails** → circuit **OPENS** again, another sleep window starts

**What counts as failure:**

- Exception thrown from `run()`
- Timeout
- Thread pool / semaphore rejection

**NOT counted as failure:**

- `BAD_REQUEST` exceptions (`HystrixBadRequestException`) — these represent client errors (e.g., validation), not service failures

**Rolling window internals:**

```
Rolling window: 10 seconds, 10 buckets

Time ──────────────────────────────────►
│ B1 │ B2 │ B3 │ B4 │ B5 │ B6 │ B7 │ B8 │ B9 │ B10│
│2/0 │1/1 │3/0 │0/2 │2/1 │1/0 │3/1 │2/0 │1/1 │2/0 │
 s/f   s/f   s/f  s/f  s/f  s/f  s/f  s/f  s/f  s/f

Total: 17 success, 6 failures = 26% error rate
requestVolumeThreshold (20) met? 23 ≥ 20 ✓
errorThresholdPercentage (50%) met? 26% < 50% ✗
→ Circuit stays CLOSED
```

As time moves forward, the oldest bucket drops off and a new one is added — the circuit breaker always evaluates the **most recent** window.

**Example scenario:**

```
t=0s    Circuit CLOSED, healthy service
t=3s    Dependency starts failing, errors accumulate
t=8s    20+ requests in window, error rate hits 55% → Circuit OPENS
t=8-13s All requests rejected immediately → fallback returned
t=13s   Sleep window expires → Circuit HALF-OPEN
t=13s   One test request sent → fails → Circuit OPENS again
t=18s   Sleep window expires → Circuit HALF-OPEN
t=18s   One test request sent → succeeds → Circuit CLOSES
t=18s+  Normal traffic resumes, counters reset
```

### Command Pattern

All Hystrix-protected calls are wrapped in a `HystrixCommand` or `HystrixObservableCommand`:

```java
public class GetUserCommand extends HystrixCommand<User> {

    private final UserService userService;
    private final Long userId;

    public GetUserCommand(UserService userService, Long userId) {
        super(HystrixCommandGroupKey.Factory.asKey("UserService"));
        this.userService = userService;
        this.userId = userId;
    }

    @Override
    protected User run() {
        return userService.getUserById(userId);
    }

    @Override
    protected User getFallback() {
        return User.defaultUser();
    }
}
```

### Execution modes

- `execute()` — synchronous, blocks and returns the result.
- `queue()` — asynchronous, returns a `Future`.
- `observe()` — returns an `Observable` that executes immediately (hot).
- `toObservable()` — returns an `Observable` that executes on subscription (cold).

## Core Features

### Thread Pool Isolation

Each dependency (command group) gets its own dedicated thread pool. If one dependency becomes latent, only its thread pool is exhausted — other dependencies continue to function.

**Default pool size:** `coreSize = 10`. If you have 5 dependencies, Hystrix creates 5 separate pools = 50 threads total.

**Sizing formula (Netflix recommendation):**

```
threadPoolSize = requests_per_second_at_peak × p99_latency_in_seconds + small_buffer
```

Example: 30 req/s at peak, p99 latency = 0.2s → `30 × 0.2 = 6 + buffer(4) = 10 threads`.

**How it works:**

1. Request comes in → Hystrix submits work to the dependency's thread pool
2. If a thread is available → executes the command on that thread
3. If pool is full and queue is full (or `maxQueueSize = -1`) → rejects immediately and triggers fallback
4. The calling thread is not blocked waiting for a slow dependency — it gets a `Future` or times out

With the default `maxQueueSize = -1` (`SynchronousQueue`), there is no queuing — if all 10 threads are busy, the 11th request is rejected instantly. This is by design: fast failure rather than letting requests pile up and cause latency spikes.

**Overhead:** Each thread pool adds overhead (thread creation, context switching). For low-traffic dependencies, consider reducing `coreSize` or using semaphore isolation instead.

**Execution timeout in thread isolation:**

The timeout is controlled by `execution.isolation.thread.timeoutInMilliseconds` (default: 1000ms). If the command doesn't complete in time, Hystrix interrupts the thread (if `interruptOnTimeout = true`), triggers the fallback, and returns the fallback result.

Configuration via `application.yml`:

```yaml
hystrix:
  command:
    default:
      execution:
        isolation:
          thread:
            timeoutInMilliseconds: 3000    # 3 seconds for all commands
    GetUserCommand:
      execution:
        isolation:
          thread:
            timeoutInMilliseconds: 5000    # 5 seconds for this specific command
```

Programmatic configuration:

```java
public class GetUserCommand extends HystrixCommand<User> {

    public GetUserCommand(UserService userService, Long userId) {
        super(Setter
            .withGroupKey(HystrixCommandGroupKey.Factory.asKey("UserService"))
            .andCommandPropertiesDefaults(
                HystrixCommandProperties.Setter()
                    .withExecutionTimeoutInMilliseconds(5000)
                    .withExecutionIsolationThreadInterruptOnTimeout(true)
            )
        );
    }
}
```

> **Important:** The timeout should be set **lower** than the dependency's own timeout (e.g., HTTP client timeout) — otherwise Hystrix timeout never fires and provides no protection.

**Queue timeout behavior:**

There is no separate queue timeout. The execution timeout (`timeoutInMilliseconds`) covers the **entire duration** — queue wait + execution time combined. If a request waits 800ms in the queue and the timeout is 1000ms, it only has 200ms left for actual execution.

Queue acceptance is controlled by `queueSizeRejectionThreshold` (dynamic, changeable at runtime), not `maxQueueSize` (static, set at startup).

Example with `coreSize=10`, `maxQueueSize=50`, `queueSizeRejectionThreshold=20`, `timeoutInMilliseconds=3000`:

1. First 10 requests → execute immediately in the thread pool
2. Requests 11–30 → queued in `LinkedBlockingQueue`
3. Request 31 → **rejected** (hits `queueSizeRejectionThreshold=20`), fallback triggered
4. A queued request that waits 2s in queue + takes 1.5s to execute → **timed out** at 3s mark, fallback triggered

### Semaphore Isolation

A lighter-weight alternative where calls execute on the calling thread but are limited by a semaphore count. Useful for high-volume, low-latency calls (e.g., in-memory cache lookups).

**How the semaphore counter works:**

The semaphore is a lock-free atomic counter (CAS-based via `AtomicInteger`):

1. Request arrives → Hystrix calls `tryAcquire()`
2. If count < `maxConcurrentRequests` → counter increments, command executes **on the calling thread**
3. If count >= `maxConcurrentRequests` → request is **rejected immediately**, fallback triggered
4. When execution completes (success or failure) → counter decrements via `release()`

Simplified internal logic:

```java
class TryableSemaphoreActual {
    private final AtomicInteger count = new AtomicInteger(0);
    private final int maxConcurrentRequests;

    boolean tryAcquire() {
        int current = count.incrementAndGet();
        if (current > maxConcurrentRequests) {
            count.decrementAndGet();
            return false;  // rejected
        }
        return true;  // permitted
    }

    void release() {
        count.decrementAndGet();
    }
}
```

Example flow with `maxConcurrentRequests = 3`:

```
Request 1 → tryAcquire() → count=1 ✓ executing...
Request 2 → tryAcquire() → count=2 ✓ executing...
Request 3 → tryAcquire() → count=3 ✓ executing...
Request 4 → tryAcquire() → count=3 ✗ REJECTED → fallback
Request 1 completes → release() → count=2
Request 5 → tryAcquire() → count=3 ✓ executing...
```

Key differences from thread isolation:
- **No separate threads** — the command runs on the same thread that called it (e.g., Tomcat request thread)
- **No timeout protection** — Hystrix can't interrupt the calling thread. If the call hangs, the calling thread hangs too
- **No queuing** — either the semaphore permits or rejects, nothing waits

### Limiting Concurrent Requests

Hystrix limits concurrent requests in both isolation strategies:

**Thread isolation** — concurrency is limited by the thread pool size + queue. `coreSize` controls max threads executing simultaneously, and `maxQueueSize` + `queueSizeRejectionThreshold` control how many additional requests can wait. Once both are full, the request is rejected and fallback is triggered.

**Semaphore isolation** — concurrency is limited by `execution.isolation.semaphore.maxConcurrentRequests` (default: 10). No thread pool, no queue — requests execute on the calling thread. Once the limit is reached, the request is rejected and fallback is triggered.

**Fallback concurrency** — fallbacks themselves have a limit: `fallback.isolation.semaphore.maxConcurrentRequests` (default: 10). Applies to both isolation strategies.

```yaml
hystrix:
  command:
    default:
      execution:
        isolation:
          strategy: SEMAPHORE
          semaphore:
            maxConcurrentRequests: 20
      fallback:
        isolation:
          semaphore:
            maxConcurrentRequests: 15
    GetUserCommand:
      execution:
        isolation:
          strategy: THREAD         # uses thread pool limits instead
  threadpool:
    UserService:
      coreSize: 15
      maxQueueSize: -1             # no queuing, reject at 16th request
```

**When to use which:**

| | Thread Pool | Semaphore |
|---|---|---|
| **Concurrency control** | Pool size + queue | Semaphore counter |
| **Overhead** | Higher (separate threads) | Lower (calling thread) |
| **Timeout support** | Yes (interrupts thread) | No (can't interrupt calling thread) |
| **Use case** | Network calls, untrusted dependencies | In-memory lookups, trusted high-volume calls |

### Fallbacks

Every command can define a fallback that executes when:

- The `run()` method throws an exception
- The circuit is open
- The thread pool or semaphore is full
- The command times out

### Request Caching

Hystrix can deduplicate calls within the same request scope using a cache key, avoiding redundant network calls.

### Request Collapsing

Request collapsing batches multiple individual requests made within a short time window into a **single backend call**, reducing network overhead.

```
Without collapsing:                    With collapsing:

Thread 1 → getUserById(1) → HTTP      Thread 1 → getUserById(1) ─┐
Thread 2 → getUserById(2) → HTTP      Thread 2 → getUserById(2) ─┼─► getUsersByIds([1,2,3]) → 1 HTTP
Thread 3 → getUserById(3) → HTTP      Thread 3 → getUserById(3) ─┘
           3 network calls                        1 network call
```

**How it works:**

1. Thread calls a collapser (e.g., `getUserById(1)`) → request is **not sent immediately**
2. The request is added to a **batch queue**
3. A timer waits for `timerDelayInMilliseconds` (default: 10ms) to collect more requests
4. When the timer fires → all queued requests are combined into a **single batch call**
5. The batch response is **mapped back** to individual requests — each thread gets its own result

**Implementation:**

```java
// 1. The batch command — executes the actual batched call
public class GetUsersBatchCommand extends HystrixCommand<List<User>> {

    private final List<Long> userIds;
    private final UserService userService;

    public GetUsersBatchCommand(List<Long> userIds, UserService userService) {
        super(HystrixCommandGroupKey.Factory.asKey("UserService"));
        this.userIds = userIds;
        this.userService = userService;
    }

    @Override
    protected List<User> run() {
        return userService.getUsersByIds(userIds);  // single batch call
    }
}

// 2. The collapser — collects individual requests and maps responses
public class GetUserCollapser extends HystrixCollapser<List<User>, User, Long> {

    private final Long userId;
    private final UserService userService;

    public GetUserCollapser(Long userId, UserService userService) {
        super(Setter.withCollapserKey(
            HystrixCollapserKey.Factory.asKey("GetUserCollapser"))
            .andCollapserPropertiesDefaults(
                HystrixCollapserProperties.Setter()
                    .withTimerDelayInMilliseconds(20)
                    .withMaxRequestsInBatch(100)
            ));
        this.userId = userId;
        this.userService = userService;
    }

    @Override
    public Long getRequestArgument() {
        return userId;
    }

    @Override
    protected HystrixCommand<List<User>> createCommand(
            Collection<CollapsedRequest<User, Long>> requests) {
        List<Long> ids = requests.stream()
            .map(CollapsedRequest::getArgument)
            .collect(Collectors.toList());
        return new GetUsersBatchCommand(ids, userService);
    }

    @Override
    protected void mapResponseToRequests(
            List<User> batchResponse,
            Collection<CollapsedRequest<User, Long>> requests) {
        int index = 0;
        for (CollapsedRequest<User, Long> request : requests) {
            request.setResponse(batchResponse.get(index++));
        }
    }
}
```

**Usage:**

```java
Future<User> user1 = new GetUserCollapser(1L, userService).queue();
Future<User> user2 = new GetUserCollapser(2L, userService).queue();
Future<User> user3 = new GetUserCollapser(3L, userService).queue();

User u1 = user1.get();  // all resolved from the single batch response
User u2 = user2.get();
User u3 = user3.get();
```

**Collapsing scopes:**

| Scope | Description |
|---|---|
| `REQUEST` | Batches requests within a single HystrixRequestContext (e.g., one HTTP request). Requires `HystrixRequestContext.initializeContext()` |
| `GLOBAL` | Batches requests across all threads in the JVM. No request context needed |

**Timeline example:**

```
t=0ms   Thread A: getUserById(1) → queued
t=3ms   Thread B: getUserById(2) → queued
t=7ms   Thread C: getUserById(3) → queued
t=10ms  Timer fires → batch: getUsersByIds([1,2,3]) → 1 HTTP call
t=35ms  Response received → mapped back to Thread A, B, C
t=12ms  Thread D: getUserById(4) → queued (new batch window starts)
t=22ms  Timer fires → batch: getUsersByIds([4]) → 1 HTTP call
```

**Trade-offs:**

- **Benefit:** Reduces network calls (N → 1), lowers connection pool and server load
- **Cost:** Adds latency of `timerDelayInMilliseconds` to every request (waiting for the batch window)
- **Best for:** High-volume, fine-grained requests to the same service (e.g., fetching user profiles by ID)
- **Not worth it:** Low-traffic services where batching rarely collects more than 1 request

## Configuration

All properties use the prefix `hystrix.command.<commandKey>.` for command-level or `hystrix.threadpool.<threadPoolKey>.` for thread pool-level configuration. Use `default` as the key to apply globally.

### Execution

| Property | Default | Description |
|---|---|---|
| `execution.isolation.strategy` | THREAD | Isolation strategy: `THREAD` or `SEMAPHORE` |
| `execution.isolation.thread.timeoutInMilliseconds` | 1000 | Command execution timeout |
| `execution.timeout.enabled` | true | Whether execution timeout is enabled |
| `execution.isolation.thread.interruptOnTimeout` | true | Whether to interrupt the executing thread on timeout |
| `execution.isolation.thread.interruptOnCancel` | false | Whether to interrupt the executing thread on cancellation |
| `execution.isolation.semaphore.maxConcurrentRequests` | 10 | Max concurrent requests when using semaphore isolation |

### Circuit Breaker

| Property | Default | Description |
|---|---|---|
| `circuitBreaker.enabled` | true | Whether the circuit breaker is enabled |
| `circuitBreaker.requestVolumeThreshold` | 20 | Minimum requests in a rolling window before the circuit can trip |
| `circuitBreaker.errorThresholdPercentage` | 50 | Error percentage at which the circuit opens |
| `circuitBreaker.sleepWindowInMilliseconds` | 5000 | Time to wait before allowing a test request through |
| `circuitBreaker.forceOpen` | false | Force the circuit open (reject all requests) |
| `circuitBreaker.forceClosed` | false | Force the circuit closed (allow all requests) |

### Fallback

| Property | Default | Description |
|---|---|---|
| `fallback.enabled` | true | Whether fallback is enabled |
| `fallback.isolation.semaphore.maxConcurrentRequests` | 10 | Max concurrent fallback executions |

### Metrics

| Property | Default | Description |
|---|---|---|
| `metrics.rollingStats.timeInMilliseconds` | 10000 | Duration of the rolling window for metrics |
| `metrics.rollingStats.numBuckets` | 10 | Number of buckets in the rolling window |
| `metrics.rollingPercentile.enabled` | true | Whether rolling percentile tracking is enabled |
| `metrics.rollingPercentile.timeInMilliseconds` | 60000 | Duration of the rolling percentile window |
| `metrics.rollingPercentile.numBuckets` | 6 | Number of buckets in the percentile rolling window |
| `metrics.rollingPercentile.bucketSize` | 100 | Max number of values stored per bucket |
| `metrics.healthSnapshot.intervalInMilliseconds` | 500 | Time between health snapshots |

### Request Context

| Property | Default | Description |
|---|---|---|
| `requestCache.enabled` | true | Whether request caching is enabled |
| `requestLog.enabled` | true | Whether request logging to HystrixRequestLog is enabled |

### Thread Pool (`hystrix.threadpool.<key>.`)

| Property | Default | Description |
|---|---|---|
| `coreSize` | 10 | Thread pool core size |
| `maximumSize` | 10 | Maximum thread pool size (only takes effect if `allowMaximumSizeToDivergeFromCoreSize` is true) |
| `allowMaximumSizeToDivergeFromCoreSize` | false | Whether `maximumSize` can be larger than `coreSize` |
| `keepAliveTimeMinutes` | 1 | Time (minutes) to keep idle threads alive above `coreSize` |
| `maxQueueSize` | -1 | Max queue size (-1 = `SynchronousQueue`, positive = `LinkedBlockingQueue`) |
| `queueSizeRejectionThreshold` | 5 | Queue rejection threshold (dynamic alternative to `maxQueueSize` which can't change at runtime) |
| `metrics.rollingStats.timeInMilliseconds` | 10000 | Duration of the rolling window for thread pool metrics |
| `metrics.rollingStats.numBuckets` | 10 | Number of buckets in the thread pool metrics rolling window |

### Collapser (`hystrix.collapser.<key>.`)

| Property | Default | Description |
|---|---|---|
| `maxRequestsInBatch` | Integer.MAX_VALUE | Max number of requests in a batch |
| `timerDelayInMilliseconds` | 10 | Delay before executing a batch |
| `requestCache.enabled` | true | Whether request caching is enabled for the collapser |

## Monitoring

Hystrix provides a real-time metrics stream (`/hystrix.stream`) that can be visualized with the **Hystrix Dashboard**. For aggregating streams across multiple instances, **Turbine** collects and merges them into a single view.

## Spring Cloud Integration

In Spring Cloud, Hystrix integrates via `@HystrixCommand` annotation:

```java
@Service
public class UserService {

    @HystrixCommand(fallbackMethod = "getDefaultUser")
    public User getUserById(Long id) {
        return restTemplate.getForObject("http://user-service/users/{id}", User.class, id);
    }

    public User getDefaultUser(Long id) {
        return User.defaultUser();
    }
}
```

Enable with `@EnableCircuitBreaker` on the application class.

## Spring Boot + Hystrix + OpenFeign Integration

OpenFeign is a declarative HTTP client. Combined with Hystrix, each Feign client method is automatically wrapped in a `HystrixCommand`, providing circuit breaking, timeouts, and fallbacks.

### Dependencies

```xml
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-starter-openfeign</artifactId>
</dependency>
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-starter-netflix-hystrix</artifactId>
</dependency>
```

### Enable Feign + Hystrix

```java
@SpringBootApplication
@EnableFeignClients
@EnableCircuitBreaker
public class Application {
    public static void main(String[] args) {
        SpringApplication.run(Application.class, args);
    }
}
```

Enable Hystrix support in Feign via `application.yml`:

```yaml
feign:
  hystrix:
    enabled: true
```

### Feign Client with Fallback

```java
@FeignClient(name = "user-service", fallback = UserClientFallback.class)
public interface UserClient {

    @GetMapping("/users/{id}")
    User getUserById(@PathVariable("id") Long id);

    @GetMapping("/users")
    List<User> getAllUsers();
}
```

```java
@Component
public class UserClientFallback implements UserClient {

    @Override
    public User getUserById(Long id) {
        return User.defaultUser();
    }

    @Override
    public List<User> getAllUsers() {
        return Collections.emptyList();
    }
}
```

The fallback class implements the same Feign interface. When Hystrix triggers (error, timeout, circuit open), the fallback method is called instead.

### Fallback Factory (with access to the cause)

To know **why** the fallback was triggered, use `FallbackFactory`:

```java
@FeignClient(name = "user-service", fallbackFactory = UserClientFallbackFactory.class)
public interface UserClient {

    @GetMapping("/users/{id}")
    User getUserById(@PathVariable("id") Long id);
}
```

```java
@Component
public class UserClientFallbackFactory implements FallbackFactory<UserClient> {

    @Override
    public UserClient create(Throwable cause) {
        return new UserClient() {
            @Override
            public User getUserById(Long id) {
                log.error("Fallback for getUserById, reason: {}", cause.getMessage());
                return User.defaultUser();
            }
        };
    }
}
```

### How Feign + Hystrix Works Internally

```
Controller → Feign Client (proxy)
                  │
                  ▼
            HystrixCommand created automatically
                  │
                  ├─► Thread pool (THREAD isolation by default)
                  │       │
                  │       ▼
                  │   Feign HTTP call (Ribbon / URL)
                  │       │
                  │   success ──► return response
                  │   failure ──► fallback
                  │
                  ├─► Circuit breaker monitors success/failure
                  └─► Timeout applies (default 1000ms)
```

Each Feign client method becomes a separate Hystrix command. The **command key** is `<FeignClientName>#<methodSignature>` (e.g., `UserClient#getUserById(Long)`).

### Configuration per Feign Client

```yaml
hystrix:
  command:
    "UserClient#getUserById(Long)":       # command key = class#method(argTypes)
      execution:
        isolation:
          thread:
            timeoutInMilliseconds: 5000
      circuitBreaker:
        requestVolumeThreshold: 10
        errorThresholdPercentage: 40
    default:
      execution:
        isolation:
          thread:
            timeoutInMilliseconds: 2000

feign:
  client:
    config:
      user-service:
        connectTimeout: 1000
        readTimeout: 4000               # must be >= Hystrix timeout
```

> **Important:** Feign has its own `connectTimeout` and `readTimeout`. Make sure Hystrix timeout is **less than or equal to** Feign's `readTimeout`, otherwise Feign timeout fires first and Hystrix doesn't control the failure behavior.

### Thread Pool per Feign Client

By default, **one thread pool per Feign client** (not per method). The thread pool key = Feign client name (the `name` attribute in `@FeignClient`). All methods of the same client share one pool.

```java
@FeignClient(name = "user-service")      // thread pool: "user-service"
public interface UserClient {
    @GetMapping("/users/{id}")
    User getUserById(@PathVariable Long id);    // same pool

    @PostMapping("/users")
    User createUser(@RequestBody User user);    // same pool
}

@FeignClient(name = "order-service")     // thread pool: "order-service"
public interface OrderClient {
    @GetMapping("/orders/{id}")
    Order getOrderById(@PathVariable Long id);  // same pool

    @GetMapping("/orders")
    List<Order> getAllOrders();                  // same pool
}

@FeignClient(name = "payment-service")   // thread pool: "payment-service"
public interface PaymentClient {
    @PostMapping("/payments")
    Payment processPayment(@RequestBody Payment payment);
}
```

This creates **3 thread pools**, each with `coreSize=10` by default = **30 threads total**:

```
user-service    → pool (10 threads) ← getUserById, createUser
order-service   → pool (10 threads) ← getOrderById, getAllOrders
payment-service → pool (10 threads) ← processPayment
```

If `user-service` becomes slow, only its 10 threads are exhausted. `order-service` and `payment-service` continue working normally — this is the **bulkhead pattern**.

To customize per client:

```yaml
hystrix:
  threadpool:
    user-service:
      coreSize: 20       # more threads for high-traffic client
    payment-service:
      coreSize: 5        # fewer threads for low-traffic client
```

## Alternatives

Since Hystrix entered maintenance mode, consider:

- **Resilience4j** — lightweight, functional, designed for Java 8+
- **Spring Cloud Circuit Breaker** — abstraction layer supporting multiple implementations
- **Sentinel** — Alibaba's flow control and circuit breaking library
