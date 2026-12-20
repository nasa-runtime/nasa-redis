package io.github.nasaruntime.redis.cache.redis.job;

import io.github.nasaruntime.redis.cache.redis.RedisProxy;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.bind.PropertySourcesPlaceholdersResolver;
import org.springframework.boot.context.properties.source.ConfigurationProperty;
import org.springframework.boot.context.properties.source.ConfigurationPropertyName;
import org.springframework.boot.context.properties.source.ConfigurationPropertySource;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.core.env.EnumerablePropertySource;
import org.springframework.core.env.Environment;
import org.springframework.core.env.SystemEnvironmentPropertySource;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;

/**
 * 业务作用：按代理登记的原始身份分离逐源配置，只有属性字段参与 Spring 宽松绑定。
 */
final class RedisJobSourceOverrides {

    private static final String PREFIX = "nasa.redis.job.sources";
    private static final String ENV_PREFIX = "NASA_REDIS_JOB_SOURCES_";
    private static final String WIRE_PATH = ".wire.json.";
    private static final String WIRE_ENV = "_WIRE_JSON_";

    /**
     * 业务作用：仅供调度器在创建来源时调用，不持有全局配置快照。
     *
     * <p>参数说明: 无。
     */
    private RedisJobSourceOverrides() {
    }

    /**
     * 业务作用：按 Spring 配置优先级向单个来源的根参数副本叠加显式覆盖。
     *
     * <p>返回：只修改当前副本。别名归属不明或同优先级的字段值冲突时拒绝绑定，不发布调度器。
     *
     * <p>参数说明：
     * @param environment 容器配置及占位符解析环境
     * @param sourceId 已核对代理归属的规范标识
     * @param target 独立的根参数副本
     */
    static void bind(Environment environment, String sourceId, RedisJobProperties target) {
        Set<String> registered = new HashSet<>();
        registered.add(sourceId);
        // 尚未创建 Scheduler 的代理也拥有自己的配置，不能让首次调用顺序决定归属。
        for (String bean : RedisProxy.qualifiers()) {
            try {
                registered.add(RedisJobSchedulers.sourceId(bean));
            } catch (IllegalArgumentException ignored) {
                // 普通 Redis 代理允许使用任务协议之外的名称，这些代理不能拥有 RedisJob 路由。
            }
        }
        String alias = fold(sourceId);
        boolean ambiguous = registered.stream().anyMatch(id -> !id.equals(sourceId) && alias.equals(fold(id)));
        var selected = new ArrayList<ConfigurationPropertySource>();
        var covered = new HashSet<ConfigurationPropertyName>();
        for (var layer : ConfigurationPropertySources.get(environment)) {
            if (!(layer.getUnderlyingSource() instanceof EnumerablePropertySource<?> raw)) {
                selected.add(nonEnumerable(layer, sourceId, ambiguous));
                continue;
            }
            var exact = new HashMap<ConfigurationPropertyName, Set<Object>>();
            var fallback = new HashMap<ConfigurationPropertyName, Set<Object>>();
            for (String key : raw.getPropertyNames()) {
                boolean system = raw instanceof SystemEnvironmentPropertySource && key.startsWith(ENV_PREFIX);
                String path = path(key, system);
                if (path == null) {
                    continue;
                }
                int split = path.lastIndexOf('.');
                // wire.json 是嵌套属性，来源名本身也可以含点，不能按第一个点切断来源。
                int nested = split + 1 - WIRE_PATH.length();
                if (nested > 0 && path.regionMatches(true, nested, WIRE_PATH, 0, WIRE_PATH.length())
                        && "defaulttyping".equals(fold(path.substring(split + 1)))) {
                    split = nested;
                }
                if (split <= 0) {
                    continue;
                }
                String owner = path.substring(0, split);
                if (!system && owner.startsWith("[") && owner.endsWith("]")) {
                    owner = owner.substring(1, owner.length() - 1);
                }
                boolean direct = !system && owner.equals(sourceId);
                if (!direct && !matchesAlias(owner, system, sourceId, registered)) {
                    continue;
                }
                var field = ConfigurationPropertyName.adapt("job" + path.substring(split), '.');
                Object value = raw.getProperty(key);
                if (value != null && !covered.contains(field)) {
                    (direct ? exact : fallback).computeIfAbsent(field, ignored -> new HashSet<>()).add(value);
                }
            }
            // 先逐字段选同层精确来源，再检查有效值。低优先级的别名不能推翻精确配置。
            fallback.putAll(exact);
            var values = new MapConfigurationPropertySource();
            for (var entry : fallback.entrySet()) {
                // 不得由属性遍历顺序决定是否开放调度，也不把原始配置值写入异常。
                if (entry.getValue().size() != 1) {
                    throw new IllegalStateException("conflicting RedisJob source override: "
                            + sourceId + " " + entry.getKey());
                }
                values.put(entry.getKey().toString(), entry.getValue().iterator().next());
            }
            covered.addAll(fallback.keySet());
            selected.add(values);
        }
        new Binder(selected, new PropertySourcesPlaceholdersResolver(environment))
                .bind("job", Bindable.ofInstance(target));
    }

    /**
     * 业务作用：在登记表中确定兼容拼写的唯一归属，避免环境变量编码把关闭项转给另一个来源。
     *
     * <p>参数说明：
     * @param owner 属性键中的原始来源段
     * @param system 是否来自大写下划线形式的系统环境变量
     * @param sourceId 正在创建的规范来源
     * @param registered 已登记的全部任务来源
     * @return 仅匹配当前来源时返回 true，属于其它来源或无效时返回 false，有多个候选时拒绝相关来源。
     */
    private static boolean matchesAlias(String owner, boolean system, String sourceId, Set<String> registered) {
        // 普通属性保留完整拼写，不能借用已登记的其它来源，也不能把 PRIMARY 等保留名折叠成有效配置。
        if (!system && (!RedisJobNames.isSourceId(owner) || registered.contains(owner))) {
            return false;
        }
        if (!matchesEncoding(owner, system, sourceId)) {
            return false;
        }
        // 环境变量中的大写和下划线是编码结果，即使碰巧等于某个原名，也不能据此排除其它来源。
        for (String id : registered) {
            if (!id.equals(sourceId) && matchesEncoding(owner, system, id)) {
                throw new IllegalStateException("ambiguous RedisJob source override: " + owner);
            }
        }
        return true;
    }

    /**
     * 业务作用：同时核对兼容别名和 Spring 用下划线分隔路径的环境变量表示。
     *
     * <p>参数说明：
     * @param owner 属性中的来源拼写
     * @param system 是否属于系统环境变量编码
     * @param id 登记表中的规范来源名
     * @return 任一种表示可指向该来源时返回 true。
     */
    private static boolean matchesEncoding(String owner, boolean system, String id) {
        String alias = fold(id);
        return alias.equals(fold(owner))
                || (system && (alias.replace('.', '_').equalsIgnoreCase(owner)
                || id.replace("-", "").replace('.', '_').equalsIgnoreCase(owner)));
    }

    /**
     * 业务作用：从配置键中保留来源原始拼写，支持属性文件、方括号映射和系统环境变量。
     *
     * <p>参数说明：
     * @param key 属性源公开的原始键
     * @param system 是否已识别出逐源环境变量前缀
     * @return 来源和属性组成的路径，非逐源配置返回 null。
     */
    private static String path(String key, boolean system) {
        if (key.startsWith(PREFIX + ".")) {
            return key.substring(PREFIX.length() + 1);
        }
        if (key.startsWith(PREFIX + "[")) {
            return key.substring(PREFIX.length());
        }
        if (system) {
            String rest = key.substring(ENV_PREFIX.length());
            int split = rest.lastIndexOf('_');
            if (split > 0) {
                int nested = split + 1 - WIRE_ENV.length();
                if (nested > 0 && rest.startsWith(WIRE_ENV, nested) && rest.endsWith("_DEFAULTTYPING")) {
                    split = nested;
                }
                return rest.substring(0, split) + rest.substring(split).replace('_', '.').toLowerCase(Locale.ROOT);
            }
        }
        return null;
    }

    /**
     * 业务作用：计算仅供比较配置别名的拼写，不用于调度器索引或 Redis 键。
     *
     * <p>参数说明：
     * @param name 配置中的来源拼写或登记标识
     * @return 忽略大小写、连字符和下划线的别名。
     */
    private static String fold(String name) {
        return name.replace("-", "").replace("_", "").toLowerCase(Locale.ROOT);
    }

    /**
     * 业务作用：为不能枚举原始键的属性源保留按需读取，同时限制其对同形来源的影响。
     *
     * <p>参数说明：
     * @param layer 当前配置层
     * @param sourceId 待绑定的来源
     * @param ambiguous 是否有其它来源共享宽松拼写
     * @return 只读取当前来源字段的配置层。找到值但无法确认唯一归属时拒绝。
     */
    private static ConfigurationPropertySource nonEnumerable(
            ConfigurationPropertySource layer, String sourceId, boolean ambiguous) {
        var prefix = ConfigurationPropertyName.adapt(PREFIX + "." + sourceId, '.');
        return name -> {
            if (name.getNumberOfElements() < 2) {
                return null;
            }
            var value = layer.getConfigurationProperty(prefix.append(name.subName(1)));
            if (value == null) {
                return null;
            }
            // 没有原始键就无法区分同形来源，不能把禁用或布局配置同时应用到多个来源。
            if (ambiguous) {
                throw new IllegalStateException("ambiguous RedisJob source override: " + sourceId);
            }
            return new ConfigurationProperty(name, value.getValue(), value.getOrigin());
        };
    }
}
