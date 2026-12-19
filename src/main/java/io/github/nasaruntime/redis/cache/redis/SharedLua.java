package io.github.nasaruntime.redis.cache.redis;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

/** 加载组件内的 UTF-8 脚本，保留注释、换行和首尾空白以稳定脚本摘要。 */
public final class SharedLua {
    /** 业务作用：禁止实例化无状态的资源读取入口。 */
    private SharedLua() {}

    /**
     * 业务作用：在使用脚本前完整读取随组件分发的 Lua 资源。
     * 参数说明：
     * - path：相对 Lua 目录的固定脚本名。
     * 返回：未经拼接或裁剪的源码，路径非法、缺失或读取失败时阻止初始化。
     */
    public static String read(String path) {
        if (!path.matches("(?:[a-z0-9_]+/)*[a-z0-9_]+[.]lua")) {
            throw new IllegalArgumentException("Lua 资源名无效");
        }
        try (InputStream stream = SharedLua.class.getResourceAsStream("/lua/" + path)) {
            if (stream == null) {
                throw new IllegalStateException("缺少 Lua 资源 " + path);
            }
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException error) {
            throw new IllegalStateException("读取 Lua 资源失败 " + path, error);
        }
    }
}
