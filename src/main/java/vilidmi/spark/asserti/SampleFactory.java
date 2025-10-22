package vilidmi.spark.asserti;

import org.apache.spark.sql.SparkSession;

import java.math.BigDecimal;
import java.time.LocalDateTime;

public class SampleFactory {

    public static DataSetBuilder someBuilder(SparkSession session) {
        final DataSetBuilder builder = new DataSetBuilder(session);
        builder.addColumn(ColumnDefinition.simpleColumn("smth", String.class));
        builder.addColumn(ColumnDefinition.simpleColumn("smthInt", Integer.class));
        builder.addColumn(ColumnDefinition.simpleColumn("smthDateTime", LocalDateTime.class));
        builder.addColumn(ColumnDefinition.simpleColumn("smthDigDechimal", BigDecimal.class));
        builder.addColumn(ColumnDefinition.simpleColumn("smthDigDechimal", BigDecimal.class));
        return builder;
    }
}
