/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.json.jackson2;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;

import com.sun.net.httpserver.HttpServer;

/**
 * A sacrificial HTTP endpoint for tests. Answers every request with {@code 200} and a minimal
 * JSON object, and remembers how many requests it has seen. Used to pin "zero outbound requests"
 * for documents that mention a remote URL — if any request arrived, the pin fails.
 */
public final class SacrificialServer implements AutoCloseable {

    private final HttpServer server;
    private final AtomicInteger hitCount = new AtomicInteger();

    private SacrificialServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            hitCount.incrementAndGet();
            byte[] body = "{\"type\":\"object\"}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
    }

    /** Starts a sacrificial server on a random port. */
    public static SacrificialServer start() {
        try {
            return new SacrificialServer();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** The base URL, e.g. {@code http://127.0.0.1:12345}. */
    public String baseUrl() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    /** The number of requests received since start. */
    public int hitCount() {
        return hitCount.get();
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
