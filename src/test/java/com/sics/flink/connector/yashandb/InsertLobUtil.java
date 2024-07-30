package com.sics.flink.connector.yashandb;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

public class InsertLobUtil {
    private static final String url = "jdbc:yasdb://192.168.8.203:2688/test";
    private static final String username = "SYS";
    private static final String password = "Cod-2022";
    private static final String YSTREAM_STOP_SERVER_FORMAT = "EXEC DBMS_YSTREAM_ADM.STOP('%s')";
    private static final String YSTREAM_DROP_SERVER_FORMAT = "EXEC DBMS_YSTREAM_ADM.DROP('%s')";
    private static final int size = 1;

    public static void main(String[] args) throws SQLException {
        List<String> all = new ArrayList<>();
        try (Connection connection = DriverManager.getConnection(url, username, password)) {
            connection.setAutoCommit(false);
            PreparedStatement statement = connection.prepareStatement("INSERT INTO test1.lob2 values(?,?,?)");
            StringBuilder builder = new StringBuilder();
            for (int i = 0; i < 100; i++) {
                builder.append(i);
            }
            for (int i = 1; i < 2; i++) {
                statement.setInt(1,3);
                statement.setString(2, builder.toString());
                statement.setString(3, builder.toString());
                statement.addBatch();
            }
            statement.executeBatch();
            connection.commit();
        }
    }
}
