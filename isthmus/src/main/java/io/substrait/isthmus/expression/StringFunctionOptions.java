package io.substrait.isthmus.expression;

import io.substrait.expression.Expression;
import io.substrait.expression.FunctionOption;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.extension.SimpleExtension.ScalarFunctionVariant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;

/**
 * The spec v0.103.0 string options supported by the corresponding Calcite operators.
 *
 * <p>{@code contains}, {@code starts_with} and {@code ends_with} also support {@code
 * case_sensitivity} CASE_INSENSITIVE, through their case-sensitive operator over {@code LOWER} of
 * both arguments ({@link CaseInsensitiveStringFunctionMapper}). The spec does not define the case
 * folding; {@code LOWER} applies Unicode lower-case mapping, so CASE_INSENSITIVE_ASCII stays
 * unsupported.
 */
final class StringFunctionOptions implements ScalarFunctionOptionPolicy {
  private static final String CASE_INSENSITIVE = "CASE_INSENSITIVE";

  private static final Map<String, Binding> BINDINGS =
      Map.ofEntries(
          Map.entry(
              "concat",
              new Binding(
                  "null_handling",
                  "ACCEPT_NULLS",
                  Set.of(SqlStdOperatorTable.CONCAT, SqlLibraryOperators.CONCAT_FUNCTION))),
          Map.entry(
              "like",
              new Binding("case_sensitivity", "CASE_SENSITIVE", Set.of(SqlStdOperatorTable.LIKE))),
          Map.entry(
              "replace",
              new Binding(
                  "case_sensitivity", "CASE_SENSITIVE", Set.of(SqlStdOperatorTable.REPLACE))),
          Map.entry(
              "starts_with",
              new Binding(
                  "case_sensitivity",
                  "CASE_SENSITIVE",
                  Set.of(SqlLibraryOperators.STARTS_WITH),
                  CaseInsensitiveStringFunctionMapper.STARTS_WITH_CASE_INSENSITIVE)),
          Map.entry(
              "ends_with",
              new Binding(
                  "case_sensitivity",
                  "CASE_SENSITIVE",
                  Set.of(SqlLibraryOperators.ENDS_WITH),
                  CaseInsensitiveStringFunctionMapper.ENDS_WITH_CASE_INSENSITIVE)),
          Map.entry(
              "contains",
              new Binding(
                  "case_sensitivity",
                  "CASE_SENSITIVE",
                  Set.of(FunctionMappings.CONTAINS),
                  CaseInsensitiveStringFunctionMapper.CONTAINS_CASE_INSENSITIVE)),
          Map.entry(
              "strpos",
              new Binding(
                  "case_sensitivity", "CASE_SENSITIVE", Set.of(SqlStdOperatorTable.POSITION))),
          Map.entry(
              "substring",
              new Binding(
                  "negative_start", "LEFT_OF_BEGINNING", Set.of(SqlStdOperatorTable.SUBSTRING))),
          Map.entry("lower", new Binding("char_set", "UTF8", Set.of(SqlStdOperatorTable.LOWER))),
          Map.entry("upper", new Binding("char_set", "UTF8", Set.of(SqlStdOperatorTable.UPPER))),
          Map.entry("initcap", new Binding("char_set", null, Set.of(SqlStdOperatorTable.INITCAP))));

  @Override
  public List<FunctionOption> forCall(RexCall call, ScalarFunctionVariant function) {
    Binding binding = binding(function);
    if (binding == null
        || binding.value() == null
        || !binding.operators().contains(call.getOperator())) {
      return List.of();
    }
    // An omitted option lets a consumer choose any supported behavior. Emit the one
    // the producer's Calcite operator actually implements instead of a YAML default.
    return List.of(
        FunctionOption.builder().name(binding.name()).addValues(binding.value()).build());
  }

  @Override
  public SqlOperator resolve(Expression.ScalarFunctionInvocation expression, SqlOperator operator) {
    Binding binding = binding(expression.declaration());
    if (binding == null) {
      return operator;
    }
    if (!expression.options().isEmpty() && !binding.operators().contains(operator)) {
      throw new UnsupportedOperationException(
          "No string option policy for Calcite operator " + operator.getName());
    }
    SqlOperator selected = operator;
    for (FunctionOption option : expression.options()) {
      if (!binding.name().equalsIgnoreCase(option.getName())) {
        throw new UnsupportedOperationException(
            "Unsupported " + expression.declaration().name() + " option: " + option.getName());
      }
      ScalarFunctionOptionPolicy.requireDeclaredValues(expression, option);
      if (binding.value() == null) {
        // The spec lists initcap's charsets without defining ASCII word boundaries.
        throw new UnsupportedOperationException(
            "No established Calcite initcap charset option policy");
      }
      // Preferences name acceptable behaviors, in order: use the first supported one, and
      // reject when none is supported.
      String preference =
          option.values().stream()
              .filter(binding::supports)
              .findFirst()
              .orElseThrow(
                  () ->
                      new UnsupportedOperationException(
                          "Calcite "
                              + expression.declaration().name()
                              + " requires "
                              + binding.name()
                              + " "
                              + binding.supportedValues()
                              + "; preferences: "
                              + option.values()));
      if (CASE_INSENSITIVE.equalsIgnoreCase(preference)) {
        selected = binding.caseInsensitive();
      }
    }
    return selected;
  }

  private static Binding binding(ScalarFunctionVariant function) {
    return DefaultExtensionCatalog.FUNCTIONS_STRING.equals(function.urn())
        ? BINDINGS.get(function.name())
        : null;
  }

  private static final class Binding {
    private final String name;
    private final String value;
    private final Set<SqlOperator> operators;
    private final SqlOperator caseInsensitive;

    private Binding(String name, String value, Set<SqlOperator> operators) {
      this(name, value, operators, null);
    }

    /**
     * @param caseInsensitive the operator that implements {@code case_sensitivity}
     *     CASE_INSENSITIVE, or {@code null} if none does
     */
    private Binding(
        String name, String value, Set<SqlOperator> operators, SqlOperator caseInsensitive) {
      this.name = name;
      this.value = value;
      this.operators = operators;
      this.caseInsensitive = caseInsensitive;
    }

    private boolean supports(String preference) {
      return value.equalsIgnoreCase(preference)
          || caseInsensitive != null && CASE_INSENSITIVE.equalsIgnoreCase(preference);
    }

    private String supportedValues() {
      return caseInsensitive == null ? value : value + " or " + CASE_INSENSITIVE;
    }

    private SqlOperator caseInsensitive() {
      return caseInsensitive;
    }

    private String name() {
      return name;
    }

    private String value() {
      return value;
    }

    private Set<SqlOperator> operators() {
      return operators;
    }
  }
}
