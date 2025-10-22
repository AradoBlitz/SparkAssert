package vilidmi.spark.asserti;

import lombok.RequiredArgsConstructor;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.DecimalType;

import java.math.BigDecimal;

@RequiredArgsConstructor
public class NumberParameters implements Parameter {

    private final Integer precision;

    private final Integer scale;

    @Override
    public DataType getSpecialType(DataType baseType) {
        if (baseType instanceof DecimalType) {
            return DataTypes.createDecimalType(precision, scale);
        }
        return baseType;
    }

    @Override
    public void validate(Object value) {

        if(value instanceof BigDecimal){
            final BigDecimal bigDecimal = (BigDecimal) value;
            if(bigDecimal.scale() > scale || bigDecimal.precision() > precision){
                throw new IllegalStateException("The number has more then specified scale or precision");
            }
        }
    }
}
