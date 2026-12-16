/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import com.sun.net.httpserver.HttpServer;

/**
 * A throwaway in-process schema registry over HTTP for tests.
 */
final class MockRegistry implements AutoCloseable {

    private final HttpServer server;
    private final String pathPrefix;
    private final AtomicInteger requestCount = new AtomicInteger();
    private final List<String> authorizationHeaders = new CopyOnWriteArrayList<>();
    private final Map<Integer, Response> responses = new ConcurrentHashMap<>();

    private MockRegistry() throws IOException {
        this("");
    }

    private MockRegistry(String pathPrefix) throws IOException {
        this.pathPrefix = pathPrefix;
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(pathPrefix + "/schemas/ids/", exchange -> {
            requestCount.incrementAndGet();
            authorizationHeaders.add(exchange.getRequestHeaders().getFirst("Authorization"));
            String path = exchange.getRequestURI().getPath();
            int id;
            try {
                id = Integer.parseInt(path.substring((pathPrefix + "/schemas/ids/").length()));
            }
            catch (NumberFormatException e) {
                send(exchange, 400, "{}");
                return;
            }
            Response response = responses.get(id);
            if (response == null) {
                send(exchange, 404, "{}");
                return;
            }
            send(exchange, response.status(), response.body());
        });
        server.start();
    }

    static MockRegistry start() {
        try {
            return new MockRegistry();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Serves the same API under a base path, e.g. {@code /apis/ccompat/v7}, like Apicurio's ccompat. */
    static MockRegistry start(String pathPrefix) {
        try {
            return new MockRegistry(pathPrefix);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    void register(int id, String schema, String schemaType) {
        String body = schemaType == null
                ? "{\"schema\":" + quoted(schema) + ",\"id\":" + id + "}"
                : "{\"schema\":" + quoted(schema) + ",\"schemaType\":\"" + schemaType + "\",\"id\":" + id + "}";
        responses.put(id, new Response(200, body));
    }

    void registerRaw(int id, int status, String body) {
        responses.put(id, new Response(status, body));
    }

    String baseUrl() {
        return "http://127.0.0.1:" + server.getAddress().getPort() + pathPrefix;
    }

    int requestCount() {
        return requestCount.get();
    }

    List<String> authorizationHeaders() {
        return authorizationHeaders;
    }

    private static String quoted(String value) {
        return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n") + "\"";
    }

    private static void send(com.sun.net.httpserver.HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/vnd.schemaregistry.v1+json");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }

    @Override
    public void close() {
        server.stop(0);
    }

    private record Response(int status, String body) {}
}
