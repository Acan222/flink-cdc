package org.cc;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;

/**
 * KingBase CDC - Table API / SQL 形态示例.
 *
 * <p>前置条件：
 * <ol>
 *   <li>KingBase V8 已开启逻辑解码（wal_level = logical），并安装 KingBase 逻辑解码插件</li>
 *   <li>将 lib/ 下两个 jar 同步到 $FLINK_HOME/lib/</li>
 * </ol>
 *
 * <p>运行参数（main 可选）：
 * <pre>
 *   --hostname 192.168.x.x --port 54321 --username SYSTEM --password ***
 *   --database testdb --schema public --tableName t_user
 * </pre>
 */
public class KbCdcSqlDemo {

    public static void main(String[] args) throws Exception {
        // 金仓 CDC jar 内部 FACTORY 通过 patternBasedFactory 加载 com.kingbase8.Driver,
        // 但用 PostgresConnection.class.getClassLoader() 查找，需要这里先主动加载注册到 DriverManager
        Class.forName("com.kingbase8.Driver");
        System.out.println("Loaded: " + Class.forName("com.kingbase8.Driver"));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(60_000);

        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);

        // 1) KingBase CDC 源表（connector 由 flink-sql-connector-kingbase-cdc 提供）
        String sourceDdl = ""
                + "CREATE TABLE kb_source ("
                + "  id INT,"
                + "  name STRING,"
                + "  age INT,"
                + "  create_time TIMESTAMP(3),"
                + "  PRIMARY KEY (id) NOT ENFORCED"
                + ") WITH ("
                + "  'connector' = 'kingbase-cdc',"
                + "  'hostname'  = '10.10.2.208',"
                + "  'port'      = '54321',"
                + "  'username'  = 'SYSTEM',"
                + "  'password'  = 'kingbase',"
                + "  'database-name' = 'sync_test',"
                + "  'schema-name'   = 'cdc_test',"
                + "  'table-name'    = 'table_name',"
                + "  'slot.name' = 'flink_slot_kb2',"
                + "  'scan.startup.mode' = 'latest-offset',"
                + "  'scan.incremental.snapshot.enabled' = 'true',"
                + "  'debezium.database.tablename.case.insensitive' = 'false',"
                + "  'debezium.lob.enabled' = 'true'"
                + ")";

        // 2) 控制台 sink
//        String sinkDdl = ""
//                + "CREATE TABLE print_sink ("
//                + "  id INT,"
//                + "  name STRING,"
//                + "  age INT"
//                + ") WITH ("
//                + "  'connector' = 'print'"
//                + ")";
        String sinkDdl = "" +
                "CREATE TABLE print_sink (" +
                "    id   INT," +
                "    name STRING," +
                "    age  INT," +
                "    create_time TIMESTAMP(3)," +
                "    PRIMARY KEY (id) NOT ENFORCED" +
                ") WITH (" +
                "    'connector' = 'kafka'," +
                "    'topic' = 'cdc_kb_test'," +
                "    'properties.bootstrap.servers' = '10.10.1.233:32271,10.10.1.233:32272,10.10.1.233:32273'," +
                "    'format' = 'canal-json'," +
                "    'canal-json.ignore-parse-errors' = 'true'," +
                "    'properties.acks' = 'all'" +
                ");";


        tEnv.executeSql(sourceDdl);
        tEnv.executeSql(sinkDdl);

        // 3) 把 CDC 源读成 changelog 流，过滤掉 UPDATE_BEFORE(-U)。
        //    canal-json 默认会把 -U 写成一条 DELETE 消息、+U 写成 UPDATE，
        //    过滤后源表一次 UPDATE 在 Kafka 只剩一条 type=UPDATE 消息（仅 after，old 为空）。
        Table filtered = tEnv.fromChangelogStream(
                tEnv.toChangelogStream(tEnv.sqlQuery("SELECT id, name, age, create_time FROM kb_source"))
                        .filter((Row row) -> row.getKind() != RowKind.UPDATE_BEFORE));
        tEnv.createTemporaryView("filtered_source", filtered);

        TableResult result = tEnv.executeSql("INSERT INTO print_sink SELECT id, name, age, create_time FROM filtered_source");
        result.print();
    }
}
