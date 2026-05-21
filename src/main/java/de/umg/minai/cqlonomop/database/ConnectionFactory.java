package de.umg.minai.cqlonomop.database;

import OMOP.MappingInfo;
import de.umg.minai.cqlonomop.profiling.ProfilingDriver;
import org.hibernate.SessionFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.MalformedURLException;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import java.util.ServiceLoader;
import java.util.logging.Level;

import static org.hibernate.cfg.JdbcSettings.*;
import static org.hibernate.cfg.MappingSettings.DEFAULT_SCHEMA;

public class ConnectionFactory {

    private static final String HIBERNATE_GENERATE_STATISTICS = "hibernate.generate_statistics";
    private static final String HIBERNATE_LOG_SLOW_QUERY = "hibernate.log_slow_query";
    private static final String HIBERNATE_STAT_LOGGER = "org.hibernate.stat";
    private static final String HIBERNATE_SESSION_METRICS_LOGGER =
            "org.hibernate.engine.internal.StatisticalLoggingSessionEventListener";
    private static final String HIBERNATE_SLOW_QUERY_LOGGER = "org.hibernate.SQL_SLOW";

    private final static Logger logger = LoggerFactory.getLogger(ConnectionFactory.class);

    private static ClassLoader classloader = null;

    private static ClassLoader ensureClassLoader(final List<Path> driverLibraries) throws MalformedURLException {
        if (classloader == null) {
            final java.net.URL[] urls = new java.net.URL[driverLibraries.size()];
            for (var i = 0; i < driverLibraries.size(); ++i) {
                urls[i] = driverLibraries.get(i).toUri().toURL();
            }
            classloader = new URLClassLoader(urls);
        }
        return classloader;
    }

    public static void loadJDBCDrivers(final List<Path> driverLibraries) {
        if (!driverLibraries.isEmpty()) {
            try {
                final var classLoader = ensureClassLoader(driverLibraries);
                final var serviceLoader = ServiceLoader.load(Driver.class, classLoader);
                for (var driver : serviceLoader) {
                    if (DriverManager.drivers()
                            .anyMatch(existingDriver -> existingDriver.getClass() == driver.getClass())) {
                        logger.info("Already registered {}", driver);
                    } else {
                        logger.info("Registering driver {} (with wrapper)", driver);
                        DriverManager.registerDriver(new JDBCDriverWrapper(driver));
                    }
                }
            } catch (IOException | SQLException e) {
                throw new RuntimeException(String.format("Failed to load and register JDBC driver library %s", "library"),
                        e);
            }
        }
    }

    public static SessionFactory createSessionFactory(final DatabaseConfiguration configuration,
                                                      final MappingInfo mappingInfo) {
        // Configure Hibernate
        final var config = new org.hibernate.cfg.Configuration();
        config.configure("de/umg/minai/cqlonomop/hibernate.cfg.xml");
        final var generateStatistics = configuration.getGenerateStatistics() != null
                ? configuration.getGenerateStatistics()
                : Boolean.getBoolean(HIBERNATE_GENERATE_STATISTICS);
        config.setProperty(HIBERNATE_GENERATE_STATISTICS, Boolean.toString(generateStatistics));
        final var slowQueryThreshold = configuration.getLogSlowQuery() != null
                ? String.valueOf(configuration.getLogSlowQuery())
                : System.getProperty(HIBERNATE_LOG_SLOW_QUERY);
        configureHibernateLogging(generateStatistics, slowQueryThreshold);
        if (slowQueryThreshold != null && !slowQueryThreshold.isBlank()) {
            config.setProperty(HIBERNATE_LOG_SLOW_QUERY, slowQueryThreshold);
        }
        final var connectionURL = configuration.getDatabaseConnectionString() != null
                ? configuration.getDatabaseConnectionString()
                : String.format("jdbc:%s://%s:%d/%s",
                configuration.getDatabaseDriver(),
                configuration.getDatabaseHost(),
                configuration.getDatabasePort(),
                configuration.getDatabaseName());

        final var effectiveConnectionURL = configuration.getProfileStatsPath() != null
            ? ProfilingDriver.withProfilingPrefix(connectionURL)
            : connectionURL;

        config.setProperty(JAKARTA_JDBC_URL, effectiveConnectionURL);
        if (configuration.getProfileStatsPath() != null) {
            config.setProperty(JAKARTA_JDBC_DRIVER, ProfilingDriver.class.getName());
        }
        config.setProperty(JAKARTA_JDBC_USER, configuration.getDatabaseUser());
        final var password = configuration.getDatabasePassword();
        if (password != null) {
            config.setProperty(JAKARTA_JDBC_PASSWORD, password);
        }
        config.setProperty(DEFAULT_SCHEMA, configuration.getDatabaseSchema());
        config.setProperty(SHOW_SQL, String.valueOf(configuration.getShowSQL()));
        // Register classes of the data model.
        mappingInfo.getDataTypeInfos().forEach(
                (name, info) -> config.addAnnotatedClass(info.getClazz()));
        return config.buildSessionFactory();
    }

    private static void configureHibernateLogging(final boolean generateStatistics,
                                                  final String slowQueryThreshold) {
        final var logManager = java.util.logging.LogManager.getLogManager();
        final var rootLogger = logManager.getLogger("");

        if (generateStatistics) {
            LoggerFactory.getLogger(HIBERNATE_STAT_LOGGER);
            LoggerFactory.getLogger(HIBERNATE_SESSION_METRICS_LOGGER);
            for (var handler : rootLogger.getHandlers()) {
                if (handler.getLevel().intValue() > Level.FINE.intValue()) {
                    handler.setLevel(Level.FINE);
                }
            }
            logManager.getLogger(HIBERNATE_STAT_LOGGER).setLevel(Level.FINE);
            logManager.getLogger(HIBERNATE_SESSION_METRICS_LOGGER).setLevel(Level.INFO);
        }

        if (slowQueryThreshold != null && !slowQueryThreshold.isBlank()) {
            LoggerFactory.getLogger(HIBERNATE_SLOW_QUERY_LOGGER);
            logManager.getLogger(HIBERNATE_SLOW_QUERY_LOGGER).setLevel(Level.INFO);
        }
    }

}
