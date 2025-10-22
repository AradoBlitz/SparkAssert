package vilidmi.spark.asserti;

import lombok.RequiredArgsConstructor;
import org.apache.spark.sql.types.DataType;

import java.time.format.DateTimeFormatter;

@RequiredArgsConstructor
public class DateTimesParameters implements Parameter{

    private final String format;

    @Override
    public DataType getSpecialType(DataType baseType) {
        return baseType;
    }

    @Override
    public void validate(Object value) {
        if(value instanceof java.sql.Date
            || value instanceof java.sql.Timestamp
            || value instanceof java.time.LocalDate
            || value instanceof java.time.LocalDateTime){
            try {
                final DateTimeFormatter formatter = DateTimeFormatter.ofPattern(format);
                if(value instanceof java.sql.Date || value instanceof java.time.LocalDate){
                    formatter.parse(((java.sql.Date)value).toLocalDate().format(formatter));
                }
                if(value instanceof java.sql.Timestamp || value instanceof java.time.LocalDateTime){
                    formatter.parse(((java.sql.Timestamp)value).toLocalDateTime().format(formatter));
                }
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("Date/time value doesn't match the specified format '" + format + "'");
            }
        }
    }
}
