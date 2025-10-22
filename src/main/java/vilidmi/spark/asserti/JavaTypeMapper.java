package vilidmi.spark.asserti;

import lombok.RequiredArgsConstructor;
import lombok.experimental.UtilityClass;

import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;

import java.math.BigDecimal;
import java.sql.Date;
import java.sql.Timestamp;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

@UtilityClass
public class JavaTypeMapper {

    private static final Map<Class<?>, ParameterizedType> JAVA_TO_SPARK = new HashMap<>();

    static {
        JAVA_TO_SPARK.put(String.class, new ParameterizedType(DataTypes.StringType, Optional.empty()));
        JAVA_TO_SPARK.put(Integer.class, new ParameterizedType(DataTypes.IntegerType, Optional.empty()));
        JAVA_TO_SPARK.put(Long.class, new ParameterizedType(DataTypes.LongType, Optional.empty()));
        JAVA_TO_SPARK.put(Float.class, new ParameterizedType(DataTypes.FloatType, Optional.empty()));
        JAVA_TO_SPARK.put(Double.class, new ParameterizedType(DataTypes.DoubleType, Optional.empty()));
        JAVA_TO_SPARK.put(Boolean.class, new ParameterizedType(DataTypes.BooleanType, Optional.empty()));
        JAVA_TO_SPARK.put(Date.class, new ParameterizedType(DataTypes.DateType, Optional.empty()));
        JAVA_TO_SPARK.put(Timestamp.class, new ParameterizedType(DataTypes.TimestampType, Optional.empty()));
        JAVA_TO_SPARK.put(BigDecimal.class, new ParameterizedType(DataTypes.createDecimalType(), Optional.empty()));
    }

    @RequiredArgsConstructor
    static class ParameterizedType {

        private final DataType baseType;

        private final Optional<Parameter> parameter;

        public DataType getEffectiveType() {
            return parameter.map(param -> param.getSpecialType(baseType)).orElse(baseType);
        }

    }

    public static DataType convertJavaTypeToSpark(Class<?> javaType) {
        final ParameterizedType mappedSparkType = JAVA_TO_SPARK.get(javaType);
        if (mappedSparkType == null) {
            throw new IllegalArgumentException("No matching Spark DataType found for JavaType: " + javaType.getSimpleName());
        }

        return mappedSparkType.getEffectiveType();
    }

    public static void validateJavaType(Class<?> javaType, Object value) {
        final ParameterizedType mappedSparkType = JAVA_TO_SPARK.get(javaType);
        if (mappedSparkType == null) {
            throw new IllegalArgumentException("No matching Spark DataType found for JavaType: " + javaType.getSimpleName());
        }

        mappedSparkType.parameter.ifPresent(parameter -> parameter.validate(value));
    }
}
