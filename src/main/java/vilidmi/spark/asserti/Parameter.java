package vilidmi.spark.asserti;

import org.apache.spark.sql.types.DataType;

public interface Parameter {

    DataType getSpecialType(DataType baseType);

    void validate(Object value);
}
