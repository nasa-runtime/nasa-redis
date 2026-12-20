/**
 * RedisJob 支持 Java、Go、Rust 共同调度、消费和接管任务。三端以相同来源、命名空间与布局
 * 路由到同一份 Redis 数据，按 Worker、合同修订号、schema 和编码选择兼容执行器。
 *
 * <p>Spring 应用通过 {@link io.github.nasaruntime.redis.cache.redis.job.EnableRedisJob}
 * 和 {@code nasa.redis.job.enabled=true} 启用任务。每个任务显式声明来源。
 * 调用 {@link io.github.nasaruntime.redis.cache.redis.job.RedisJobSchedulers#scheduler(String)}
 * 选择调度器。逐源配置按字段覆盖根配置，来源未知、禁用或归属不明时应停止提交。
 *
 * <p>手工任务通过 {@link io.github.nasaruntime.redis.cache.redis.job.RedisJobScheduler#triggerJson(String, String, Object)}
 * 登记。若响应丢失，在去重窗口内用原来源、任务、请求标识和参数重试。
 * 通过 {@link io.github.nasaruntime.redis.cache.redis.job.RedisJobScheduler#findRun(String, String)}
 * 查询终态，按来源观察健康和执行容量。
 *
 * <p>租约过期后其他执行器可重新领取。业务写入前调用
 * {@link io.github.nasaruntime.redis.cache.redis.job.RedisJobContext#checkpoint()}，
 * 下游应拒绝旧令牌并按业务键去重。混合部署可跨端执行 Fanout 分片，
 * 同一来源和命名空间内的取消与回收应交给一种兼容的协调器实现。
 */
package io.github.nasaruntime.redis.cache.redis.job;
