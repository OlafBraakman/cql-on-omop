package de.umg.minai.cqlonomop.profiling;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.*;
import java.util.Arrays;
import java.util.Properties;
import java.util.logging.Logger;

public final class ProfilingDriver implements Driver {

    private static final String PREFIX = "jdbc:profiling:";

    static {
        try {
            DriverManager.registerDriver(new ProfilingDriver());
        } catch (SQLException e) {
            throw new RuntimeException(String.format("Failed to register profiling JDBC driver: %s", e), e);
        }
    }

    public static String withProfilingPrefix(final String url) {
        return PREFIX + url;
    }

    @Override
    public Connection connect(final String url,
                              final Properties info) throws SQLException {
        if (!acceptsURL(url)) {
            return null;
        }
        final String delegateUrl = url.substring(PREFIX.length());
        final Driver delegateDriver = DriverManager.getDriver(delegateUrl);
        final Connection delegateConnection = delegateDriver.connect(delegateUrl, info);
        if (delegateConnection == null) {
            throw new SQLException(String.format("Delegate driver returned null for URL '%s'", delegateUrl));
        }
        return wrapConnection(delegateConnection);
    }

    @Override
    public boolean acceptsURL(final String url) {
        return url != null && url.startsWith(PREFIX);
    }

    @Override
    public DriverPropertyInfo[] getPropertyInfo(final String url,
                                                final Properties info) throws SQLException {
        final String delegateUrl = acceptsURL(url) ? url.substring(PREFIX.length()) : url;
        return DriverManager.getDriver(delegateUrl).getPropertyInfo(delegateUrl, info);
    }

    @Override
    public int getMajorVersion() {
        return 1;
    }

    @Override
    public int getMinorVersion() {
        return 0;
    }

    @Override
    public boolean jdbcCompliant() {
        return false;
    }

    @Override
    public Logger getParentLogger() throws SQLFeatureNotSupportedException {
        throw new SQLFeatureNotSupportedException();
    }

    private static Connection wrapConnection(final Connection delegate) {
        final InvocationHandler handler = (proxy, method, args) -> {
            final String methodName = method.getName();
            try {
                final Object result = method.invoke(delegate, args);
                if (result instanceof PreparedStatement preparedStatement
                        && ("prepareStatement".equals(methodName) || "prepareCall".equals(methodName))) {
                    final String sql = args != null && args.length > 0 && args[0] instanceof String
                            ? (String) args[0]
                            : null;
                    return wrapStatement(preparedStatement, sql);
                }
                if (result instanceof Statement statement && "createStatement".equals(methodName)) {
                    return wrapStatement(statement, null);
                }
                return result;
            } catch (InvocationTargetException e) {
                throw e.getTargetException();
            }
        };
        return (Connection) Proxy.newProxyInstance(
                delegate.getClass().getClassLoader(),
                new Class[]{Connection.class},
                handler
        );
    }

    private static Statement wrapStatement(final Statement delegate,
                                           final String preparedSql) {
        final Class<?>[] interfaces = computeStatementInterfaces(delegate);
        final InvocationHandler handler = new StatementInvocationHandler(delegate, preparedSql);
        return (Statement) Proxy.newProxyInstance(delegate.getClass().getClassLoader(), interfaces, handler);
    }

    private static Class<?>[] computeStatementInterfaces(final Statement statement) {
        if (statement instanceof CallableStatement) {
            return new Class[]{CallableStatement.class};
        }
        if (statement instanceof PreparedStatement) {
            return new Class[]{PreparedStatement.class};
        }
        return new Class[]{Statement.class};
    }

    private static final class StatementInvocationHandler implements InvocationHandler {

        private static final String[] EXECUTE_METHODS = {
                "execute",
                "executeQuery",
                "executeUpdate",
                "executeLargeUpdate",
                "executeBatch",
                "executeLargeBatch"
        };

        private final Statement delegate;

        private final String preparedSql;

        private StatementInvocationHandler(final Statement delegate,
                                           final String preparedSql) {
            this.delegate = delegate;
            this.preparedSql = preparedSql;
        }

        @Override
        public Object invoke(final Object proxy,
                             final Method method,
                             final Object[] args) throws Throwable {
            final String methodName = method.getName();
            if (!isExecuteMethod(methodName)) {
                try {
                    return method.invoke(this.delegate, args);
                } catch (InvocationTargetException e) {
                    throw e.getTargetException();
                }
            }

            final String sql = extractSql(this.preparedSql, args);
            final long startMs = System.currentTimeMillis();
            final long startNs = System.nanoTime();
            try {
                final Object result = method.invoke(this.delegate, args);
                final long endMs = System.currentTimeMillis();
                final long durationMs = nanosToMillis(System.nanoTime() - startNs);
                ProfileStats.recordJdbcQuery(sql, startMs, endMs, durationMs, true, null);
                return result;
            } catch (InvocationTargetException e) {
                final Throwable target = e.getTargetException();
                final long endMs = System.currentTimeMillis();
                final long durationMs = nanosToMillis(System.nanoTime() - startNs);
                ProfileStats.recordJdbcQuery(sql, startMs, endMs, durationMs, false, String.valueOf(target));
                throw target;
            }
        }

        private static boolean isExecuteMethod(final String methodName) {
            return Arrays.stream(EXECUTE_METHODS).anyMatch(methodName::equals);
        }

        private static String extractSql(final String preparedSql,
                                         final Object[] args) {
            if (args != null && args.length > 0 && args[0] instanceof String) {
                return (String) args[0];
            }
            return preparedSql;
        }

        private static long nanosToMillis(final long nanos) {
            return Math.max(0L, nanos / 1_000_000L);
        }
    }
}
