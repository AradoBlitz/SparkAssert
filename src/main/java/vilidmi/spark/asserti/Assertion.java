package vilidmi.spark.asserti;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import java.time.LocalDateTime;
import java.util.List;

public class Assertion {

    public static void assertDataFrameEqual(Dataset<Row> expected, Dataset<Row> actual){
        final var actualDiff = actual.except(expected);
        final var expectedDiff = expected.except(actual);

        final StringBuilder sb = new StringBuilder();

        if(!actualDiff.isEmpty()){
            sb.append("Actual DataFrame differ from expected:\n")
                    .append(actualDiff.toString())
                    //.append(actualDiff.show(100,100,false))
                    .append("\n");
        }

        if(!actualDiff.isEmpty()){
            sb.append("Actual DataFrame differ from actual:\n")
                    .append(expectedDiff.toString())
                    //.append(expectedDiff.show(100,100,false))
                    .append("\n");
        }

        if(!expectedDiff.isEmpty() || !actualDiff.isEmpty()){
            fail(sb.toString());
        }
    }

    static void fail(String message){
        throw new AssertionError(message);
    }

    public static void main(String[] args) {
        final SparkSession spark = null;
        final Dataset<Row> result =  spark.createDataFrame(List.of(
                        RowFactory.create("v1", LocalDateTime.now(), 500)
                ),new StructType().add("field1", DataTypes.StringType)
                        .add("field2", DataTypes.IntegerType))
                .orderBy("field2"); // source of result;
        final Dataset<Row> expected =  spark.createDataFrame(List.of(
                RowFactory.create("v1", LocalDateTime.now(), 500)
        ),new StructType().add("field1", DataTypes.StringType)
                .add("field2", DataTypes.IntegerType))
                .orderBy("field2");
        Assertion.assertDataFrameEqual(expected,result);
    }
}
