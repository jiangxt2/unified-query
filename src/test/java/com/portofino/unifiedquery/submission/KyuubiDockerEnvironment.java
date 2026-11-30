/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.portofino.unifiedquery.submission;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.HostConfig;
import com.github.dockerjava.api.model.Ports;
import com.portofino.unifiedquery.ITVersions;
import java.time.Duration;
import java.util.Optional;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

/** Owns the local Kyuubi container used by the submission integration suites. */
public final class KyuubiDockerEnvironment implements AutoCloseable {
  private static final int REST_PORT = 10099;
  private static final String DEFAULTS_FILE = "/opt/kyuubi/conf/kyuubi-defaults.conf";

  private GenericContainer<?> container;
  private String uri;

  /** Starts the configured external endpoint or the repository-pinned local image. */
  public String start() {
    if (uri != null) {
      return uri;
    }

    uri = Optional.ofNullable(System.getenv("UQ_KYUUBI_URI"))
        .map(String::trim)
        .filter(value -> !value.isEmpty())
        .orElse(null);
    if (uri != null) {
      return uri;
    }

    String image = ITVersions.getInstance().image("kyuubi");

    container = new GenericContainer<>(DockerImageName.parse(image))
        .withExposedPorts(REST_PORT)
        .withCreateContainerCmdModifier(command -> {
          HostConfig hostConfig = command.getHostConfig();
          if (hostConfig == null) {
            hostConfig = HostConfig.newHostConfig();
          }
          Ports bindings = new Ports();
          bindings.bind(
              new ExposedPort(REST_PORT),
              Ports.Binding.bindIpAndPort("127.0.0.1", REST_PORT));
          command.withHostConfig(hostConfig.withPortBindings(bindings));
        })
        .withCopyFileToContainer(
            MountableFile.forClasspathResource("kyuubi/kyuubi-defaults.conf"), DEFAULTS_FILE)
        .withImagePullPolicy(imageName -> false)
        .waitingFor(Wait.forHttp("/api/v1/sessions").forPort(REST_PORT).forStatusCode(200))
        .withStartupTimeout(Duration.ofMinutes(3));

    try {
      container.start();
      uri = "http://127.0.0.1:" + REST_PORT;
      return uri;
    } catch (RuntimeException error) {
      try {
        close();
      } catch (RuntimeException cleanupError) {
        error.addSuppressed(cleanupError);
      }
      throw new IllegalStateException(
          "Failed to start the local Kyuubi IT image " + image
              + "; ensure it is available locally and port " + REST_PORT + " is free",
          error);
    }
  }

  @Override
  public void close() {
    GenericContainer<?> current = container;
    container = null;
    uri = null;
    if (current != null) {
      current.stop();
    }
  }
}
