# KingBase jar 放置目录

请将以下两个 jar 拷贝到本目录后才能编译运行：

1. **kingbase8-8.6.0.jar** — KingBase V8 JDBC 驱动
   - 来源：KingBase 安装目录 `Server/jdbc/kingbase8-8.6.0.jar`
   - 或官网 https://www.kingbase.com.cn/ 下载

2. **flink-sql-connector-kingbase-cdc.jar** — KingBase Flink CDC 连接器
   - 来源：KingBase 安装目录 `ClientTools/3rdParty/flink/` 或联系金仓技术支持
   - 该 jar 内部封装了 debezium-connector-kingbase 与 KingBase 逻辑解码插件

> 注意：pom.xml 中这两个依赖已用 `system` scope 引用，jar 必须放在本目录。
> Flink 集群部署时，请将这两个 jar 同步拷贝到 `$FLINK_HOME/lib/`。
