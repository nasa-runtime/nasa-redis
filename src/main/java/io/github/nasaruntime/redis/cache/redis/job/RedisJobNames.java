package io.github.nasaruntime.redis.cache.redis.job;

import java.util.regex.Pattern;

/**
 * 业务作用：统一约束会进入 Redis 键、Stream 与跨语言信封的业务名称。
 */
final class RedisJobNames {

    private static final Pattern SAFE = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._:-]{0,127}");
    static final String BEAN_SUFFIX = "RedisProxy";

    /**
     * 业务作用：阻止实例化，确保名称约束只通过统一静态门禁执行。
     *
     * <p>参数说明: 无。
     */
    private RedisJobNames() {}

    /**
     * 业务作用：在解释 Bean 别名或生成 Redis 键前校验来源原文，避免非法拼写取得已登记来源的身份。
     *
     * <p>参数说明：
     * @param qualifier 调用方提供的来源名，可带外侧普通空格
     * @return 去掉外侧普通空格的来源名。原文超过 1024 字节、空白名称、控制字符或非 ASCII 字符会被拒绝。
     */
    static String trimQualifier(String qualifier) {
        // trim 会同时裁掉 NUL 等控制字符，必须先检查原文，不能让非法输入命中已有路由。
        if (qualifier == null || qualifier.length() > 1024 || qualifier.chars().anyMatch(c -> c < ' ' || c > '~')) {
            throw new IllegalArgumentException("RedisJob qualifier must contain at most 1024 printable ASCII bytes");
        }
        String value = qualifier.trim();
        if (value.isEmpty()) {
            throw new IllegalArgumentException("RedisJob qualifier must not be blank");
        }
        return value;
    }

    /**
     * 业务作用：识别 Java 本地的代理后缀，保留具名来源本身的大小写。
     *
     * <p>参数说明：
     * @param value 来源名或剥离一层后缀后的名称
     * @return 名称以 RedisProxy 结尾时返回 true，忽略后缀大小写。
     */
    static boolean hasBeanSuffix(String value) {
        return value.regionMatches(true, value.length() - BEAN_SUFFIX.length(), BEAN_SUFFIX, 0, BEAN_SUFFIX.length());
    }

    /**
     * 业务作用：限制三端共享的来源身份，避免本地代理别名取得独立键空间。
     *
     * <p>参数说明：
     * @param value 已检查原始拼写并去除外侧普通空格的来源标识
     * @return 可用于逐源配置和持久键的标识，非法名称、保留别名和含分隔符的名称被拒绝。
     */
    static String requireSourceId(String value) {
        // 本地调用别名不能独立派生任务键。
        if (!isSourceId(value)) {
            throw new IllegalArgumentException("invalid or reserved RedisJob qualifier");
        }
        return value;
    }

    /**
     * 业务作用：在共享来源登记和普通逐源属性匹配时使用相同的名称约束，避免别名折叠绕过保留名。
     *
     * <p>参数说明：
     * @param value 待判定的完整名称，不再裁剪或解释本地别名
     * @return 符合协议且不属于保留拼写时返回 true。
     */
    static boolean isSourceId(String value) {
        // 冒号分隔来源和命名空间。默认源只持久化 primary，default 留给 Rust 的资源登记入口。
        return value != null && SAFE.matcher(value).matches() && value.indexOf(':') < 0
                && !hasBeanSuffix(value) && !"default".equals(value)
                && (!"primary".equalsIgnoreCase(value) || "primary".equals(value));
    }

    /**
     * 业务作用：拒绝空白、过长或包含控制字符的协议名称，避免键路由歧义。
     *
     * @param value 待校验名称
     * @param field 字段名
     * @return 去除首尾空白后的名称。
     */
    static String requireName(String value, String field) {
        if (value == null || !SAFE.matcher(value.trim()).matches()) {
            throw new IllegalArgumentException(field + " contains unsupported characters");
        }
        return value.trim();
    }
}
