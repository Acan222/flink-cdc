package org.cc;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;

/**
 * KingBase CDC - DataStream 形态示例.
 *
 * <p>策略：用 Table API 声明 CDC 源，再 toDataStream 转为 DataStream&lt;Row&gt;，
 * 这样可以走 KingBase CDC 的 SQL connector，避免手写 FlinkCDCOperatorSource。
 * 如果需要纯 DataStream 自定义 sourceFunction，请改用
 * com.ververica.cdc.connectors.kingbase.KingBaseSource（如官方提供）。
 */
public class KbCdcStreamDemo {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(10_000);

        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);

        tEnv.executeSql(
                "CREATE TABLE kb_source ("
                + "  id INT,"
                + "  name STRING,"
                + "  PRIMARY KEY (id) NOT ENFORCED"
                + ") WITH ("
                + "  'connector' = 'kingbase-cdc',"
                + "  'hostname'  = '192.168.1.100',"
                + "  'port'      = '54321',"
                + "  'username'  = 'SYSTEM',"
                + "  'password'  = '***',"
                + "  'database-name' = 'testdb',"
                + "  'schema-name'   = 'public',"
                + "  'table-name'    = 't_user',"
                + "  'decoding.plugin.name' = 'decoderbufs',"
                + "  'slot.name' = 'flink_slot_kb_stream'"
                + ")");

        Table table = tEnv.sqlQuery("SELECT id, name FROM kb_source");
        DataStream<Row> stream = tEnv.toDataStream(table, Row.class);

        stream.print("kb-cdc");

        env.execute("KbCdcStreamDemo");
    }
}
