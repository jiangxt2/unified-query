package com.portofino.unifiedquery;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Locale;
import java.util.regex.Pattern;

/** Loads the repository-level, test-only integration component manifest. */
public final class ITVersions {

  private static final String MANIFEST = "it-versions.json";
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static volatile ITVersions instance;

  private final Path path;
  private final JsonNode root;

  private ITVersions(Path path, JsonNode root) {
    this.path = path;
    this.root = root;
    validate();
  }

  public static ITVersions getInstance() {
    ITVersions current = instance;
    if (current == null) {
      synchronized (ITVersions.class) {
        current = instance;
        if (current == null) {
          current = load(locateRepositoryRoot(Paths.get(System.getProperty("user.dir"))));
          instance = current;
        }
      }
    }
    return current;
  }

  static ITVersions load(Path repositoryRoot) {
    Path manifest = repositoryRoot.resolve(MANIFEST);
    if (!Files.isRegularFile(manifest)) {
      throw new IllegalStateException("Missing IT version manifest: " + manifest.toAbsolutePath());
    }
    try {
      JsonNode root = MAPPER.readTree(manifest.toFile());
      if (root == null || !root.isObject()) {
        throw new IllegalStateException("IT version manifest must contain a JSON object: " + manifest);
      }
      return new ITVersions(manifest, root);
    } catch (IOException error) {
      throw new IllegalStateException("Invalid IT version manifest: " + manifest, error);
    }
  }

  static Path locateRepositoryRoot(Path start) {
    Path current = start.toAbsolutePath().normalize();
    while (current != null) {
      if (Files.isRegularFile(current.resolve(MANIFEST))) {
        return current;
      }
      current = current.getParent();
    }
    throw new IllegalStateException("Cannot locate repository root containing " + MANIFEST +
        " from " + start.toAbsolutePath());
  }

  public String version(String component) {
    return required(component, "version");
  }

  public String image(String component) {
    return required(component, "image");
  }

  public String image(String component, String role) {
    JsonNode componentNode = component(component);
    JsonNode images = componentNode.get("images");
    if (images == null || !images.isObject()) {
      throw invalid("Missing images object for component '" + component + "'");
    }
    return requiredText(images, role,
        "Missing image role '" + role + "' for component '" + component + "'");
  }

  public Path path() {
    return path;
  }

  static String dorisComponent(String configured) {
    if (configured == null || configured.isEmpty()) {
      return "doris";
    }
    if ("doris".equals(configured) || "doris_4_0".equals(configured)) {
      return configured;
    }
    throw new IllegalArgumentException("Unknown UQ_DORIS_IT_COMPONENT: " + configured);
  }

  static boolean matchesDorisVersion(String actual, String expected) {
    return actual != null && Pattern.compile("(?<![0-9.])" + Pattern.quote(expected) + "(?![0-9.])")
        .matcher(actual).find();
  }

  private void validate() {
    for (String component : new String[]{
        "gravitino", "doris", "doris_4_0", "clickhouse", "clickhouse_legacy", "clickhouse_24_8",
        "clickhouse_estimates", "clickhouse_26_8",
        "mysql", "postgresql", "hive", "kyuubi", "ldap"}) {
      String version = version(component);
      if (!version.matches("[0-9]+(?:\\.[0-9]+){1,3}")) {
        throw invalid("Component '" + component + "' has non-exact version '" + version + "'");
      }
      if ("doris".equals(component) || "doris_4_0".equals(component)) {
        image(component, "fe");
        image(component, "be");
      } else {
        image(component);
      }
    }
  }

  private JsonNode component(String name) {
    String normalized = name.toLowerCase(Locale.ROOT);
    JsonNode value = root.get(normalized);
    if (value == null || !value.isObject()) {
      throw invalid("Missing component '" + normalized + "'");
    }
    return value;
  }

  private String required(String component, String field) {
    return requiredText(component(component), field,
        "Missing field '" + field + "' for component '" + component + "'");
  }

  private String requiredText(JsonNode owner, String field, String message) {
    JsonNode value = owner.get(field);
    if (value == null || !value.isTextual() || value.asText().trim().isEmpty()) {
      throw invalid(message);
    }
    return value.asText().trim();
  }

  private IllegalStateException invalid(String message) {
    return new IllegalStateException(message + " in " + path.toAbsolutePath());
  }
}
