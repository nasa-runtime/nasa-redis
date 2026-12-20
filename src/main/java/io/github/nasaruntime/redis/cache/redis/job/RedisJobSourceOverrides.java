package io.github.nasaruntime.redis.cache.redis.job;

import io.github.nasaruntime.redis.cache.redis.RedisProxy;
import org.springframework.boot.context.properties.bind.BindException;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.bind.PropertySourcesPlaceholdersResolver;
import org.springframework.boot.context.properties.source.ConfigurationProperty;
import org.springframework.boot.context.properties.source.ConfigurationPropertyName;
import org.springframework.boot.context.properties.source.ConfigurationPropertySource;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.core.env.CompositePropertySource;
import org.springframework.core.env.EnumerablePropertySource;
import org.springframework.core.env.Environment;
import org.springframework.core.env.PropertySource;
import org.springframework.core.env.SystemEnvironmentPropertySource;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * 业务作用：按代理登记的原始身份分离逐源配置，只有属性字段参与 Spring 宽松绑定。
 */
final class RedisJobSourceOverrides {

    private static final String PREFIX = "nasa.redis.job.sources";
    private static final String ENV_PREFIX = "NASA_REDIS_JOB_SOURCES_";
    private static final String WIRE_PATH = ".wire.json.";
    private static final Pattern FIELD_DASH = Pattern.compile("-([a-z])");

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
        var candidates = registered.stream().filter(id -> alias.equals(fold(id))).toList();
        String encoded = environmentId(sourceId);
        var peers = registered.stream()
                .filter(id -> !alias.equals(fold(id)) && encoded.equals(environmentId(id)))
                .toList();
        var layers = new ArrayList<ConfigurationPropertySource>();
        collectLayers(ConfigurationPropertySources.get(environment), layers);
        var selected = new ArrayList<ConfigurationPropertySource>();
        for (var layer : layers) {
            if (!(layer.getUnderlyingSource() instanceof EnumerablePropertySource<?> raw)) {
                selected.add(nonEnumerable(layer, sourceId, candidates, peers));
                continue;
            }
            var exact = new HashMap<ConfigurationPropertyName, List<String>>();
            var fallback = new HashMap<ConfigurationPropertyName, List<String>>();
            var ambiguous = new HashSet<String>();
            var environmentKeys = new ArrayList<String>();
            for (String key : raw.getPropertyNames()) {
                // 来源和多词字段都可能包含下划线。等 Binder 指明完整字段后再切分，避免把容量等限制误归给其它来源。
                if (raw instanceof SystemEnvironmentPropertySource && key.startsWith(ENV_PREFIX)) {
                    environmentKeys.add(key);
                    continue;
                }
                String path = path(key);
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
                if (owner.startsWith("[") && owner.endsWith("]")) {
                    owner = owner.substring(1, owner.length() - 1);
                }
                var match = classify(owner, false, sourceId, registered);
                if (match == Match.NONE) {
                    continue;
                }
                // 枚举只记录归属。提前拒绝会让低层环境变量阻断已经由高层原名明确配置的来源。
                if (match == Match.AMBIGUOUS) {
                    ambiguous.add(key);
                }
                var field = ConfigurationPropertyName.adapt("job" + path.substring(split), '.');
                var index = match == Match.EXACT ? exact : fallback;
                index.computeIfAbsent(field, ignored -> new ArrayList<>()).add(key);
            }
            // 高层可能只能按名查询。由 Binder 逐字段决定访问哪一层，不能提前用低层冲突阻断已覆盖的字段。
            if (!exact.isEmpty() || !fallback.isEmpty() || !environmentKeys.isEmpty()) {
                selected.add(field -> {
                    var value = readField(raw, sourceId, field, exact.get(field), Set.of());
                    if (value != null) {
                        return value;
                    }
                    return readAliases(raw, sourceId, field, fallback.get(field), ambiguous, environmentKeys, registered);
                });
            }
        }
        try {
            new Binder(selected, new PropertySourcesPlaceholdersResolver(environment))
                    .bind("job", Bindable.ofInstance(target));
        } catch (BindException failure) {
            // 只还原逐源拒绝原因，类型转换、占位符等绑定失败仍保留 Spring 的字段诊断。
            if (failure.getCause() instanceof InvalidOverride invalid) {
                throw invalid;
            }
            throw failure;
        }
    }

    /**
     * 业务作用：按 Spring 查找顺序展开嵌套组合源，保留子源各自的键名编码和逐字段优先级。
     *
     * <p>返回：依次追加叶子层，不读取属性值。子源转换失败时向上抛出异常。
     *
     * <p>参数说明：
     * @param sources 当前层按优先级排列的属性源
     * @param layers 接收展开后可独立查询的属性源
     */
    private static void collectLayers(Iterable<ConfigurationPropertySource> sources,
                                      List<ConfigurationPropertySource> layers) {
        for (var layer : sources) {
            // 组合源的枚举接口要求全部子源可枚举。直接枚举会让一个只支持按名查询的子源阻断无关来源启动。
            if (layer.getUnderlyingSource() instanceof CompositePropertySource composite) {
                collectLayers(ConfigurationPropertySources.from(composite.getPropertySources()), layers);
            } else {
                layers.add(layer);
            }
        }
    }

    /**
     * 业务作用：按完整字段后缀识别环境变量的来源，与同层普通别名一起裁决归属和取值冲突。
     *
     * <p>参数说明：
     * @param raw 当前配置层
     * @param sourceId 正在绑定的规范来源
     * @param field Binder 请求的完整字段路径，包含绑定根节点
     * @param aliases 当前字段的普通别名键，缺失时为 null
     * @param ambiguous 当前层归属不唯一的普通别名键
     * @param environmentKeys 当前层全部逐源环境变量键
     * @param registered 已登记的任务来源，用于检查环境变量是否会同时指向多个来源
     * @return 当前层的唯一有效值，缺值时返回 null 继续继承。生效的别名归属不明或值冲突时拒绝启动。
     */
    private static ConfigurationProperty readAliases(PropertySource<?> raw, String sourceId,
                                                     ConfigurationPropertyName field, List<String> aliases,
                                                     Set<String> ambiguous, List<String> environmentKeys,
                                                     Set<String> registered) {
        if (environmentKeys.isEmpty() || field.getNumberOfElements() < 2) {
            return readField(raw, sourceId, field, aliases, ambiguous);
        }
        // Spring 环境变量查询把连字符映射为下划线，Boot 紧凑拼写则省略连字符。两者都保留嵌套路径。
        String path = field.subName(1).toString();
        String separated = "_" + environmentId(path);
        String compact = "_" + environmentId(path.replace("-", ""));
        var keys = aliases == null ? new ArrayList<String>() : new ArrayList<>(aliases);
        var conflicts = new HashSet<>(ambiguous);
        for (String key : environmentKeys) {
            String suffix = key.endsWith(separated) ? separated : compact;
            if (!key.endsWith(suffix) || key.length() <= ENV_PREFIX.length() + suffix.length()) {
                continue;
            }
            String owner = key.substring(ENV_PREFIX.length(), key.length() - suffix.length());
            var match = classify(owner, true, sourceId, registered);
            if (match == Match.NONE) {
                continue;
            }
            // 两种写法同级，不能用枚举顺序决定执行上限，也不能将同一个环境变量同时分配给多个调度器。
            if (match == Match.AMBIGUOUS) {
                conflicts.add(key);
            }
            keys.add(key);
        }
        return readField(raw, sourceId, field, keys, conflicts);
    }

    /**
     * 业务作用：仅在当前层实际承担该字段时核对同优先级的原始值，避免遍历顺序改变调度准入。
     *
     * <p>参数说明：
     * @param raw 保留原始属性拼写的当前配置层
     * @param sourceId 待启动的规范来源
     * @param field Binder 正在读取的属性字段
     * @param keys 同一来源、同一优先级下该字段的原始键，未声明时为 null
     * @param ambiguous 当前层可能指向多个来源的原始键，精确原名不参与别名匹配
     * @return 唯一有效值对应的属性，未提供值时返回 null 以继续查找，归属不明或值冲突时拒绝启动。
     */
    private static ConfigurationProperty readField(PropertySource<?> raw, String sourceId,
                                                   ConfigurationPropertyName field, List<String> keys,
                                                   Set<String> ambiguous) {
        if (keys == null) {
            return null;
        }
        Object value = null;
        for (String key : keys) {
            Object candidate = raw.getProperty(key);
            if (candidate == null) {
                continue;
            }
            // 只有实际参与绑定的值才有路由影响。此时仍无法确定归属就不能发布调度器或继承更低层的值。
            if (ambiguous.contains(key)) {
                throw new InvalidOverride("ambiguous RedisJob source override: " + sourceId + " " + field);
            }
            // 不允许后读到的别名覆盖相反的启停或布局指令，异常中只暴露来源和字段名。
            if (value != null && !value.equals(candidate)) {
                throw new InvalidOverride("conflicting RedisJob source override: " + sourceId + " " + field);
            }
            value = candidate;
        }
        return value == null ? null : new ConfigurationProperty(field, value, null);
    }

    /**
     * 业务作用：区分逐源准入拒绝与 Spring 的一般字段绑定异常。
     */
    private static final class InvalidOverride extends IllegalStateException {

        /**
         * 业务作用：保留阻止调度器发布的来源归属或取值冲突原因。
         *
         * <p>参数说明：
         * @param message 不含配置值的拒绝原因
         */
        private InvalidOverride(String message) {
            super(message);
        }
    }

    private enum Match {
        NONE,
        EXACT,
        ALIAS,
        AMBIGUOUS
    }

    /**
     * 业务作用：按登记表标记当前层的原名和兼容别名，把歧义裁决推迟到实际读取该字段时。
     *
     * <p>参数说明：
     * @param owner 属性键中的原始来源段
     * @param system 是否来自大写下划线形式的系统环境变量
     * @param sourceId 正在创建的规范来源
     * @param registered 已登记的全部任务来源
     * @return 区分无关键、精确原名、唯一别名和歧义别名，不读取属性值。
     */
    private static Match classify(String owner, boolean system, String sourceId, Set<String> registered) {
        if (!system && owner.equals(sourceId)) {
            return Match.EXACT;
        }
        // 普通属性保留完整拼写，不能借用已登记的其它来源，也不能把 PRIMARY 等保留名折叠成有效配置。
        if (!system && (!RedisJobNames.isSourceId(owner) || registered.contains(owner))) {
            return Match.NONE;
        }
        if (!matchesEncoding(owner, system, sourceId)) {
            return Match.NONE;
        }
        // 环境变量中的大写和下划线是编码结果，即使碰巧等于某个原名，也不能据此排除其它来源。
        for (String id : registered) {
            if (!id.equals(sourceId) && matchesEncoding(owner, system, id)) {
                return Match.AMBIGUOUS;
            }
        }
        return Match.ALIAS;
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
                || (system && (environmentId(id).equalsIgnoreCase(owner)
                || alias.replace('.', '_').equalsIgnoreCase(owner)
                || id.replace("-", "").replace('.', '_').equalsIgnoreCase(owner)));
    }

    /**
     * 业务作用：识别 Spring 按环境变量查询时可能合并的来源名，不改变代理登记名和 Redis 键。
     *
     * <p>参数说明：
     * @param id 登记表中的来源原名
     * @return 将路径分隔符和连字符映射为下划线后的大写来源段。
     */
    private static String environmentId(String id) {
        return id.replace('.', '_').replace('-', '_').toUpperCase(Locale.ROOT);
    }

    /**
     * 业务作用：从普通配置键中保留来源原始拼写，支持属性文件和方括号映射。
     *
     * <p>参数说明：
     * @param key 属性源公开的原始键
     * @return 来源和属性组成的路径，非逐源配置返回 null。
     */
    private static String path(String key) {
        if (key.startsWith(PREFIX + ".")) {
            return key.substring(PREFIX.length() + 1);
        }
        if (key.startsWith(PREFIX + "[")) {
            return key.substring(PREFIX.length());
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
     * 业务作用：为只能按名查询的属性源构造原始键，来源保持登记拼写，仅转换属性字段。
     *
     * <p>参数说明：
     * @param id 登记表中的原始来源标识
     * @param field 去掉绑定根节点后的字段路径
     * @return 点号和方括号形式的同层候选键，嵌套路径保留层级。
     */
    private static List<String> originalKeys(String id, String field) {
        var keys = new ArrayList<String>();
        var prefixes = List.of(PREFIX + "." + id + ".", PREFIX + "[" + id + "].", PREFIX + ".[" + id + "].");
        var camel = FIELD_DASH.matcher(field).replaceAll(match -> match.group(1).toUpperCase(Locale.ROOT));
        for (String prefix : prefixes) {
            keys.add(prefix + field);
            if (!camel.equals(field)) {
                keys.add(prefix + camel);
                keys.add(prefix + field.replace('-', '_'));
            }
        }
        return keys;
    }

    /**
     * 业务作用：在只能按名查询的层中，逐个核实同形来源能否按登记原名独立取得当前字段。
     *
     * <p>参数说明：
     * @param raw 保存当前层原始属性的提供方
     * @param sourceId 正在绑定的登记原名
     * @param candidates 共享宽松拼写的登记来源，包含当前来源
     * @param name Binder 当前请求的完整属性名
     * @return 全组缺值时继续向下查找。各原名的值均独立时仅返回当前来源的值，否则拒绝绑定。
     */
    private static ConfigurationProperty originalField(PropertySource<?> raw, String sourceId,
                                                       List<String> candidates, ConfigurationPropertyName name) {
        String field = name.subName(1).toString();
        if (candidates.size() == 1) {
            return readField(raw, sourceId, name, originalKeys(sourceId, field), Set.of());
        }
        ConfigurationProperty selected = null;
        var values = new HashSet<>();
        for (String id : candidates) {
            var value = readField(raw, id, name, originalKeys(id, field), Set.of());
            if (value != null) {
                values.add(value.getValue());
                if (id.equals(sourceId)) {
                    selected = value;
                }
            }
        }
        // 缺少任一原名或多个原名共用同一值时无法证明归属，不能让某个来源误用根配置或其它来源的覆盖。
        if (!values.isEmpty() && values.size() != candidates.size()) {
            throw new InvalidOverride("ambiguous RedisJob source override: " + sourceId);
        }
        return selected;
    }

    /**
     * 业务作用：在无法枚举原始键时复核同一环境变量可能对应的其它来源，避免单个覆盖值跨源生效。
     *
     * <p>参数说明：
     * @param raw 按名读取当前字段的属性源
     * @param peers 环境变量编码相同的其它登记来源
     * @param field 不含来源段的字段路径
     * @param value 当前来源按原名取得的值
     * @return 同层其它候选原名读到相同值时返回 true，无法证明两者独立配置。
     */
    private static boolean sharedLookup(PropertySource<?> raw, List<String> peers, String field, Object value) {
        for (String peer : peers) {
            for (String key : originalKeys(peer, field)) {
                if (value.equals(raw.getProperty(key))) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * 业务作用：按字段优先查询登记原名，避免大小写或下划线被折叠后遗漏禁用和命名空间。
     *
     * <p>参数说明：
     * @param layer 当前配置层
     * @param sourceId 待绑定的来源
     * @param candidates 共享宽松拼写的全部登记标识，包括当前来源
     * @param peers 宽松拼写不同但环境变量编码相同的其它来源
     * @return 仅在高层未提供该字段时读取当前层。取值归属不唯一时拒绝创建调度器。
     */
    private static ConfigurationPropertySource nonEnumerable(
            ConfigurationPropertySource layer, String sourceId, List<String> candidates, List<String> peers) {
        var normalized = ConfigurationPropertyName.adapt(sourceId, '.');
        var prefix = ConfigurationPropertyName.of(PREFIX).append(normalized);
        boolean ambiguous = candidates.size() > 1;
        return name -> {
            if (name.getNumberOfElements() < 2) {
                return null;
            }
            var field = name.subName(1);
            if (layer.getUnderlyingSource() instanceof PropertySource<?> raw) {
                var exact = originalField(raw, sourceId, candidates, name);
                if (exact != null) {
                    // 按名查询可能委托给环境变量。无法证明归属时拒绝发布，防止任务写入另一来源指定的空间。
                    if (sharedLookup(raw, peers, field.toString(), exact.getValue())) {
                        throw new InvalidOverride("ambiguous RedisJob source override: " + sourceId);
                    }
                    return exact;
                }
            }
            // 仅在原名缺值时兼容 Spring 规范键。禁止把路径层级不同的名称或保留名借给当前来源。
            if (!RedisJobNames.isSourceId(normalized.toString()) || !fold(sourceId).equals(fold(normalized.toString()))) {
                return null;
            }
            var value = layer.getConfigurationProperty(prefix.append(field));
            if (value == null) {
                return null;
            }
            // 没有原始键就无法区分同形来源，不能把禁用或布局配置同时应用到多个来源。
            if (ambiguous) {
                throw new InvalidOverride("ambiguous RedisJob source override: " + sourceId);
            }
            return new ConfigurationProperty(name, value.getValue(), value.getOrigin());
        };
    }
}
