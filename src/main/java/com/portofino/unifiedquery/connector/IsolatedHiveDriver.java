package com.portofino.unifiedquery.connector;

import java.io.IOException;
import java.net.JarURLConnection;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Enumeration;
import java.util.Properties;
import java.util.function.Supplier;
import java.util.logging.Logger;

/**
 * Loads the optional Hive standalone JDBC driver in an isolated class loader.
 *
 * <p>Hive 2.3's standalone artifact embeds old logging classes with binary APIs
 * that conflict with the application's current Log4j version. Keeping the
 * standalone artifact child-first prevents those private implementation details
 * from leaking into, or being resolved from, the application's class path. The
 * public JDBC interfaces remain parent-loaded, so callers and HikariCP continue
 * to use the ordinary {@link Driver}/{@link Connection} contracts.</p>
 */
public final class IsolatedHiveDriver implements Driver {
    static final String DRIVER_JAR_PROPERTY = "unifiedquery.hive.jdbc.jar";
    static final String DRIVER_JAR_ENV = "UQ_HIVE_JDBC_JAR";
    private static final String HIVE_DRIVER_CLASS = "org.apache.hive.jdbc.HiveDriver";
    private static final String HIVE_DRIVER_RESOURCE = "org/apache/hive/jdbc/HiveDriver.class";
    private final ChildFirstClassLoader isolatedLoader;
    private final Driver delegate;

    public IsolatedHiveDriver() {
        try {
            URL driverLocation = locateDriverLocation();
            isolatedLoader = new ChildFirstClassLoader(
                    new URL[]{driverLocation}, IsolatedHiveDriver.class.getClassLoader());
            delegate = withContextClassLoader(() -> {
                try {
                    Class<?> driverClass = Class.forName(HIVE_DRIVER_CLASS, true, isolatedLoader);
                    return (Driver) driverClass.getDeclaredConstructor().newInstance();
                } catch (ReflectiveOperationException exception) {
                    throw new DriverLoadingException(exception);
                }
            });
        } catch (Exception exception) {
            throw new IllegalStateException(
                    "Unable to load the optional Hive JDBC driver. Enable the Maven 'hive' "
                            + "profile or set " + DRIVER_JAR_PROPERTY + " (environment: "
                            + DRIVER_JAR_ENV + ") to hive-jdbc-*-standalone.jar.",
                    exception);
        }
    }

    @Override
    public Connection connect(String url, Properties info) throws SQLException {
        return withContextClassLoaderSql(() -> delegate.connect(url, info));
    }

    @Override
    public boolean acceptsURL(String url) throws SQLException {
        return withContextClassLoaderSql(() -> delegate.acceptsURL(url));
    }

    @Override
    public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) throws SQLException {
        return withContextClassLoaderSql(() -> delegate.getPropertyInfo(url, info));
    }

    @Override
    public int getMajorVersion() {
        return withContextClassLoader(delegate::getMajorVersion);
    }

    @Override
    public int getMinorVersion() {
        return withContextClassLoader(delegate::getMinorVersion);
    }

    @Override
    public boolean jdbcCompliant() {
        return withContextClassLoader(delegate::jdbcCompliant);
    }

    @Override
    public Logger getParentLogger() throws SQLFeatureNotSupportedException {
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        thread.setContextClassLoader(isolatedLoader);
        try {
            return delegate.getParentLogger();
        } finally {
            thread.setContextClassLoader(previous);
        }
    }

    static URL locateDriverLocation() throws IOException, URISyntaxException {
        String explicitPath = firstNonBlank(
                System.getProperty(DRIVER_JAR_PROPERTY), System.getenv(DRIVER_JAR_ENV));
        if (explicitPath != null) {
            Path path = Paths.get(explicitPath).toAbsolutePath().normalize();
            if (!Files.isRegularFile(path) || !Files.isReadable(path)) {
                throw new IOException("Hive JDBC standalone JAR is not a readable file: " + path);
            }
            return path.toUri().toURL();
        }

        ClassLoader loader = IsolatedHiveDriver.class.getClassLoader();
        Enumeration<URL> resources = loader.getResources(HIVE_DRIVER_RESOURCE);
        while (resources.hasMoreElements()) {
            URL resource = resources.nextElement();
            if ("jar".equalsIgnoreCase(resource.getProtocol())) {
                JarURLConnection connection = (JarURLConnection) resource.openConnection();
                connection.setUseCaches(false);
                return connection.getJarFileURL();
            }
            if ("file".equalsIgnoreCase(resource.getProtocol())) {
                URI uri = resource.toURI();
                Path root = Paths.get(uri);
                for (String ignored : HIVE_DRIVER_RESOURCE.split("/")) {
                    root = root.getParent();
                }
                if (root != null) {
                    return root.toUri().toURL();
                }
            }
        }
        throw new IOException("Resource not found: " + HIVE_DRIVER_RESOURCE);
    }

    private static String firstNonBlank(String first, String second) {
        if (first != null && !first.trim().isEmpty()) {
            return first.trim();
        }
        if (second != null && !second.trim().isEmpty()) {
            return second.trim();
        }
        return null;
    }

    private <T> T withContextClassLoader(Supplier<T> operation) {
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        thread.setContextClassLoader(isolatedLoader);
        try {
            return operation.get();
        } finally {
            thread.setContextClassLoader(previous);
        }
    }

    private <T> T withContextClassLoaderSql(SqlSupplier<T> operation) throws SQLException {
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        thread.setContextClassLoader(isolatedLoader);
        try {
            return operation.get();
        } finally {
            thread.setContextClassLoader(previous);
        }
    }

    @FunctionalInterface
    private interface SqlSupplier<T> {
        T get() throws SQLException;
    }

    private static final class DriverLoadingException extends RuntimeException {
        private DriverLoadingException(ReflectiveOperationException cause) {
            super(cause);
        }
    }

    private static final class ChildFirstClassLoader extends URLClassLoader {
        private ChildFirstClassLoader(URL[] urls, ClassLoader parent) {
            super(urls, parent);
        }

        @Override
        protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            synchronized (getClassLoadingLock(name)) {
                Class<?> loaded = findLoadedClass(name);
                if (loaded == null) {
                    if (isParentFirst(name)) {
                        loaded = super.loadClass(name, false);
                    } else {
                        try {
                            loaded = findClass(name);
                        } catch (ClassNotFoundException notInHiveArtifact) {
                            loaded = super.loadClass(name, false);
                        }
                    }
                }
                if (resolve) {
                    resolveClass(loaded);
                }
                return loaded;
            }
        }

        private static boolean isParentFirst(String name) {
            return name.startsWith("java.")
                    || name.startsWith("javax.")
                    || name.startsWith("jdk.")
                    || name.startsWith("sun.")
                    || name.startsWith("com.sun.")
                    || name.startsWith("org.w3c.")
                    || name.startsWith("org.xml.")
                    || name.startsWith("org.ietf.")
                    // Hive 2.3.9 standalone embeds Log4j 2.6.2. Always use the
                    // application's patched logging stack instead of making the
                    // vulnerable embedded implementation reachable.
                    || name.startsWith("org.apache.logging.log4j.")
                    || name.startsWith("org.apache.log4j.")
                    || name.startsWith("org.slf4j.")
                    || name.equals(IsolatedHiveDriver.class.getName());
        }
    }
}
