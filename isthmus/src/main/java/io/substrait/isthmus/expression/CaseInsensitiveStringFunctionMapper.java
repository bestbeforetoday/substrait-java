package io.substrait.isthmus.expression;

import io.substrait.expression.Expression;
import io.substrait.expression.FunctionArg;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlBasicFunction;
import org.apache.calcite.sql.SqlFunction;
import org.apache.calcite.sql.SqlFunctionCategory;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.OperandTypes;
import org.apache.calcite.sql.type.ReturnTypes;
import org.apache.calcite.sql.type.SqlTypeFamily;

/**
 * Imports {@code contains}, {@code starts_with} and {@code ends_with} with {@code case_sensitivity}
 * CASE_INSENSITIVE as their case-sensitive Calcite form over {@code LOWER} of both arguments, which
 * Calcite can execute.
 *
 * <p>{@link StringFunctionOptions} selects one of the operators defined here when CASE_INSENSITIVE
 * is the first supported preference. They only carry that choice to this mapper and are never left
 * in a converted plan. The expansion is not matched back, so it exports as the case-sensitive
 * function over {@code lower} of both arguments, which has the same meaning.
 */
final class CaseInsensitiveStringFunctionMapper implements ScalarFunctionMapper {
  /** Case-insensitive {@code contains}, expanded to {@code POSITION(LOWER(s) IN LOWER(i)) > 0}. */
  static final SqlFunction CONTAINS_CASE_INSENSITIVE = marker("CONTAINS_CASE_INSENSITIVE");

  /** Case-insensitive {@code starts_with}, expanded to {@code STARTS_WITH(LOWER(i), LOWER(s))}. */
  static final SqlFunction STARTS_WITH_CASE_INSENSITIVE = marker("STARTS_WITH_CASE_INSENSITIVE");

  /** Case-insensitive {@code ends_with}, expanded to {@code ENDS_WITH(LOWER(i), LOWER(s))}. */
  static final SqlFunction ENDS_WITH_CASE_INSENSITIVE = marker("ENDS_WITH_CASE_INSENSITIVE");

  private static final Map<SqlOperator, SqlOperator> AFFIX_TESTS =
      Map.of(
          STARTS_WITH_CASE_INSENSITIVE, SqlLibraryOperators.STARTS_WITH,
          ENDS_WITH_CASE_INSENSITIVE, SqlLibraryOperators.ENDS_WITH);

  private static SqlFunction marker(String name) {
    return SqlBasicFunction.create(
        name,
        ReturnTypes.BOOLEAN_NULLABLE,
        OperandTypes.family(SqlTypeFamily.CHARACTER, SqlTypeFamily.CHARACTER),
        SqlFunctionCategory.STRING);
  }

  @Override
  public Optional<SubstraitFunctionMapping> toSubstrait(RexCall call) {
    return Optional.empty();
  }

  @Override
  public Optional<RexNode> toCalcite(
      Expression.ScalarFunctionInvocation expression,
      SqlOperator operator,
      List<RexNode> arguments,
      RelDataType returnType,
      RexBuilder rexBuilder) {
    boolean contains = operator == CONTAINS_CASE_INSENSITIVE;
    if (!contains && !AFFIX_TESTS.containsKey(operator) || arguments.size() != 2) {
      return Optional.empty();
    }
    List<RexNode> lowerCase =
        arguments.stream()
            .map(argument -> rexBuilder.makeCall(SqlStdOperatorTable.LOWER, argument))
            .collect(Collectors.toList());
    if (contains) {
      return Optional.of(
          ContainsFunctionMapper.positionTest(
              lowerCase.get(0), lowerCase.get(1), returnType, rexBuilder));
    }
    return Optional.of(rexBuilder.makeCall(returnType, AFFIX_TESTS.get(operator), lowerCase));
  }

  @Override
  public Optional<List<FunctionArg>> getExpressionArguments(
      Expression.ScalarFunctionInvocation expression) {
    return Optional.empty();
  }
}
