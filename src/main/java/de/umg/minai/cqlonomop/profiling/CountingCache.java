package de.umg.minai.cqlonomop.profiling;

import org.hl7.elm.r1.FunctionDef;
import org.hl7.elm.r1.FunctionRef;
import org.hl7.elm.r1.VersionedIdentifier;
import org.opencds.cqf.cql.engine.execution.Cache;
import org.opencds.cqf.cql.engine.execution.ExpressionResult;

import java.util.Map;

public final class CountingCache extends Cache {

    @Override
    public ExpressionResult getCachedExpression(final VersionedIdentifier libraryIdentifier,
                                                final String expressionName) {
        final var result = super.getCachedExpression(libraryIdentifier, expressionName);
        ProfileStats.recordCacheLookup(result != null);
        return result;
    }

    @Override
    public FunctionDef getCachedFunctionDef(final FunctionRef functionRef) {
        final var result = super.getCachedFunctionDef(functionRef);
        ProfileStats.recordCacheLookup(result != null);
        return result;
    }

    public static CountingCache fromCache(final Cache source) {
        final var target = new CountingCache();
        target.setExpressionCaching(source.isExpressionCachingEnabled());

        source.getExpressions().forEach((library, expressions) ->
                expressions.forEach((name, value) -> target.cacheExpression(library, name, value)));

        source.getFunctionCache().forEach(target::cacheFunctionDef);
        return target;
    }

    public Map<VersionedIdentifier, Map<String, ExpressionResult>> snapshotExpressions() {
        return getExpressions();
    }
}
