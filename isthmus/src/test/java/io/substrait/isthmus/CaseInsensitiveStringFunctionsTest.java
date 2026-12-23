package io.substrait.isthmus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.substrait.expression.Expression;
import io.substrait.expression.ExpressionCreator;
import io.substrait.expression.FunctionOption;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.isthmus.SubstraitRelNodeConverter.Context;
import io.substrait.isthmus.expression.ExpressionRexConverter;
import io.substrait.isthmus.expression.ScalarFunctionConverter;
import io.substrait.isthmus.expression.WindowFunctionConverter;
import io.substrait.relation.Project;
import io.substrait.relation.Rel;
import io.substrait.type.Type;
import java.util.ArrayList;
import java.util.List;
import org.apache.calcite.DataContexts;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rex.RexExecutorImpl;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * {@code contains}, {@code starts_with} and {@code ends_with} with {@code case_sensitivity}
 * CASE_INSENSITIVE convert to their case-sensitive Calcite form over {@code LOWER} of both
 * arguments.
 */
class CaseInsensitiveStringFunctionsTest extends PlanTestBase {
  private final ScalarFunctionConverter scalar =
      new ScalarFunctionConverter(extensions.scalarFunctions(), typeFactory);
  private final WindowFunctionConverter window =
      new WindowFunctionConverter(extensions.windowFunctions(), typeFactory);
  private final ExpressionRexConverter toRex =
      new ExpressionRexConverter(typeFactory, scalar, window, TypeConverter.DEFAULT);

  private static FunctionOption caseSensitivity(String... values) {
    return FunctionOption.builder().name("case_sensitivity").addValues(values).build();
  }

  private Expression.ScalarFunctionInvocation call(
      String function, Expression input, Expression substring, FunctionOption option) {
    boolean nullable = input.getType().nullable() || substring.getType().nullable();
    return sb.scalarFn(
        DefaultExtensionCatalog.FUNCTIONS_STRING,
        function + ":str_str",
        nullable ? N.BOOLEAN : R.BOOLEAN,
        List.of(input, substring),
        List.of(option));
  }

  private static Expression string(String value) {
    return value == null
        ? ExpressionCreator.typedNull(N.STRING)
        : ExpressionCreator.string(false, value);
  }

  private Boolean evaluate(Expression expression) {
    RexNode rex = expression.accept(toRex, Context.newContext());
    List<RexNode> reduced = new ArrayList<>();
    new RexExecutorImpl(DataContexts.EMPTY).reduce(creator.rex(), List.of(rex), reduced);
    return assertInstanceOf(RexLiteral.class, reduced.get(0)).getValueAs(Boolean.class);
  }

  private Project projectOverColumns(String function, FunctionOption option) {
    Type type = N.STRING;
    Rel scan = sb.namedScan(List.of("strings"), List.of("input", "substring"), List.of(type, type));
    return sb.project(
        rel ->
            List.of(call(function, sb.fieldReference(rel, 0), sb.fieldReference(rel, 1), option)),
        sb.remap(2),
        scan);
  }

  @ParameterizedTest
  @CsvSource({
    "contains, '>(POSITION(LOWER($1), LOWER($0)), 0)'",
    "starts_with, 'STARTS_WITH(LOWER($0), LOWER($1))'",
    "ends_with, 'ENDS_WITH(LOWER($0), LOWER($1))'"
  })
  void caseInsensitiveCallsCompareTheLowerCaseArguments(String function, String expected) {
    Project project = projectOverColumns(function, caseSensitivity("CASE_INSENSITIVE"));
    RexNode rex = project.getExpressions().get(0).accept(toRex, Context.newContext());
    assertEquals(expected, rex.toString());
    assertTrue(rex.getType().isNullable());
  }

  @ParameterizedTest
  @CsvSource(
      value = {
        "contains, abcdefg, CdE, true",
        "contains, ÉCOLE, cole, true",
        "contains, abcdefg, xyz, false",
        "contains, abcdefg, '', true",
        "contains, abcdefg, , ",
        "starts_with, abcd, AB, true",
        "starts_with, École, éc, true",
        "starts_with, abcd, BC, false",
        "starts_with, , ab, ",
        "ends_with, abcd, CD, true",
        "ends_with, LYCÉE, cée, true",
        "ends_with, abcd, BC, false",
        "ends_with, abcd, , "
      })
  void caseInsensitiveCallsExecuteInCalcite(
      String function, String input, String substring, Boolean expected) {
    assertEquals(
        expected,
        evaluate(
            call(function, string(input), string(substring), caseSensitivity("CASE_INSENSITIVE"))));
  }

  @ParameterizedTest
  @CsvSource({
    "contains, abcdefg, CdE",
    "starts_with, abcd, AB",
    "ends_with, abcd, CD",
  })
  void caseSensitivityIsTakenFromTheFirstSupportedPreference(
      String function, String input, String substring) {
    Expression in = string(input);
    Expression sub = string(substring);
    assertEquals(
        true,
        evaluate(call(function, in, sub, caseSensitivity("CASE_INSENSITIVE", "CASE_SENSITIVE"))));
    assertEquals(
        true,
        evaluate(
            call(
                function, in, sub, caseSensitivity("CASE_INSENSITIVE_ASCII", "CASE_INSENSITIVE"))));
    assertEquals(
        false,
        evaluate(call(function, in, sub, caseSensitivity("CASE_SENSITIVE", "CASE_INSENSITIVE"))));
    assertEquals(
        false,
        evaluate(
            call(function, in, sub, caseSensitivity("CASE_INSENSITIVE_ASCII", "CASE_SENSITIVE"))));
  }

  /** {@code LOWER} folds every letter, so it cannot implement ASCII-only case folding. */
  @ParameterizedTest
  @ValueSource(strings = {"contains", "starts_with", "ends_with"})
  void asciiOnlyCaseInsensitivityIsRejected(String function) {
    Expression.ScalarFunctionInvocation call =
        call(function, string("abcd"), string("AB"), caseSensitivity("CASE_INSENSITIVE_ASCII"));
    UnsupportedOperationException failure =
        assertThrows(
            UnsupportedOperationException.class, () -> call.accept(toRex, Context.newContext()));
    assertTrue(failure.getMessage().contains("CASE_INSENSITIVE"), failure.getMessage());
  }

  /**
   * The expansion is not matched back: it exports as the case-sensitive function over {@code lower}
   * of both arguments, which has the same meaning.
   */
  @ParameterizedTest
  @CsvSource({"contains, gt", "starts_with, starts_with", "ends_with, ends_with"})
  void caseInsensitiveCallsExportAsCaseSensitiveCallsOfLowerCase(
      String function, String exportedFunction) {
    Project project = projectOverColumns(function, caseSensitivity("CASE_INSENSITIVE"));
    RelNode calcite = substraitToCalcite.convert(project);
    Rel back = SubstraitRelVisitor.convert(calcite, converterProvider);
    Expression.ScalarFunctionInvocation exported =
        assertInstanceOf(
            Expression.ScalarFunctionInvocation.class, ((Project) back).getExpressions().get(0));
    assertEquals(exportedFunction, exported.declaration().name());
    Expression.ScalarFunctionInvocation caseSensitive =
        function.equals("contains")
            ? assertInstanceOf(
                Expression.ScalarFunctionInvocation.class, exported.arguments().get(0))
            : exported;
    assertEquals(
        function.equals("contains") ? "strpos" : function, caseSensitive.declaration().name());
    assertEquals(List.of(caseSensitivity("CASE_SENSITIVE")), caseSensitive.options());
    for (Object argument : caseSensitive.arguments()) {
      assertEquals(
          "lower",
          assertInstanceOf(Expression.ScalarFunctionInvocation.class, argument)
              .declaration()
              .name());
    }
  }
}
