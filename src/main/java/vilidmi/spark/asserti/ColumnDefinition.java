package vilidmi.spark.asserti;

import lombok.Getter;
import lombok.RequiredArgsConstructor;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;

import java.util.function.BiConsumer;
import java.util.function.Function;

@Getter
@RequiredArgsConstructor
public class ColumnDefinition {

    private final String name;

    private final Class<?> type;

    private final boolean nullable;

    private final Metadata metadata;

    public StructField toStructField(Function<Class<?>, DataType> conversionFunction) {
        return new StructField(name, conversionFunction.apply(type), nullable, metadata);
    }

    public void validateValue(Object value, BiConsumer<Class<?>, Object> validator) {
        final Class<?> expectedType;
        if (value != null) {
            expectedType = getType();
            if (expectedType != value.getClass()) {
                throw new IllegalArgumentException("Expected: " + expectedType.getSimpleName() + ", but got " + value.getClass().getSimpleName());
            }
            validator.accept(expectedType, value);
        }
    }

    public static ColumnDefinition simpleColumn(String name, Class<?> type) {
        return new ColumnDefinition(name, type, true, Metadata.empty());
    }
}
