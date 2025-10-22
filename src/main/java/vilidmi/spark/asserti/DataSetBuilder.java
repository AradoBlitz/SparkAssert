package vilidmi.spark.asserti;

import lombok.RequiredArgsConstructor;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

import java.util.ArrayList;
import java.util.List;

@RequiredArgsConstructor
public class DataSetBuilder {

    private final SparkSession spark;

    private final List<Object[]> rows = new ArrayList<>();

    private final List<ColumnDefinition> columns = new ArrayList<>();

    public DataSetBuilder defineSchema(String[] columnNames, Class<?>[] columnTypes, boolean[] nullable, Metadata[] metadata) {
        if(columnNames.length != columnTypes.length
        || columnNames.length != nullable.length
        || columnNames.length != metadata.length){
            throw new IllegalArgumentException(
                    String.format("All arrays must have the same length: columnNames %d, columnTypes %d, metadata %d",
                                columnNames.length, columnTypes.length, nullable.length, metadata.length));
        }

        for(int i = 0; i< columnNames.length; i++){
            columns.add(new ColumnDefinition(columnNames[i], columnTypes[i], nullable[i], metadata[i]));
        }
        return this;
    }

    public DataSetBuilder addColumn(ColumnDefinition columnDefinition) {
        columns.add(columnDefinition);
        return this;
    }

    //mutator: T+, t* → void|t|T
    public DataSetBuilder addRecord(Object... values){
        rows.add(values.clone());
        return this;
    }

   /*
    creator: t* → T
    producer: T+, t* → T
    observer: T+, t* → t
    mutator: T+, t* → void|t|T
    ?
    */
    private void validateValuesAgainstSchema(Object[] values) {
        if(columns.size() != values.length) {
            throw new IllegalArgumentException("Number of values doesn't match number of columns in schema!");
        }

        for (int i = 0; i < values.length; i++) {
            final ColumnDefinition columnDef = columns.get(i);
            final Object value = values[i];

            if(value == null && !columnDef.isNullable()){
                throw new IllegalArgumentException(String.format("Null value is not allowed for non-null column %s at index %d",
                        columnDef.getName(), i + 1));
            }

            try {} catch (IllegalArgumentException e){
                throw new IllegalArgumentException("Validation failed for column " + i + ": " + e.getMessage(), e);
            }
        }
    }

    // observer: T+, t* → t
    //creator: t* → T ?xxx
    public Dataset<Row> build(){
        final List<Row> rowList = new ArrayList<>();
        for (Object[] row : rows) {
            rowList.add(RowFactory.create(row));
        }
        final StructType schema = new StructType(columns.stream()
                .map(column -> column.toStructField(JavaTypeMapper::convertJavaTypeToSpark))
                .toArray(StructField[]::new));

        return spark.createDataFrame(rowList, schema);
    }
}
