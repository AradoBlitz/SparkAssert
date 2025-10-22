package vilidmi.spark.asserti;

import lombok.RequiredArgsConstructor;
import org.apache.spark.sql.types.DataType;

@RequiredArgsConstructor
public class StringParameters implements Parameter {

    private final Integer maxLength;

    @Override
    public DataType getSpecialType(DataType baseType) {
        return baseType;
    }

    @Override
    public void validate(Object value) {
        if (value instanceof String) {
            final String s = (String) value;
            if (s.length() > maxLength) {
                throw new IllegalStateException("The string exceeds the maximum length limit.");
            }
        }
    }
}
