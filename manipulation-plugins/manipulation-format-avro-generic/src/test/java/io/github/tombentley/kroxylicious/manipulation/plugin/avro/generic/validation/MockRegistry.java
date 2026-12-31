/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.validation;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import com.sun.net.httpserver.HttpServer;

/**
 * A throwaway in-process schema registry over HTTP for tests. {@code GET /schemas/ids/{id}} serves the
 * registered response; unknown ids get a 404.
 */
final class MockRegistry implements AutoCloseable {

    private final HttpServer server;
    private final AtomicInteger requestCount = new AtomicInteger();
    private final Map<Integer, Response> responses = new ConcurrentHashMap<>();

    private MockRegistry() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/schemas/ids/", exchange -> {
            requestCount.incrementAndGet();
            String path = exchange.getRequestURI().getPath();
            int id;
            try {
                id = Integer.parseInt(path.substring("/schemas/ids/".length()));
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
            try {
                send(exchange, response.status(), response.body());
            }
            catch (IOException e) {
                exchange.close();
            }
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

    /** Registers an AVRO schema to be served for {@code id}. */
    void register(int id, String schema) {
        register(id, schema, "JSON");
    }

    void register(int id, String schema, String schemaType) {
        String body = schemaType == null
                ? "{\"schema\":" + quoted(schema) + ",\"id\":" + id + "}"
                : "{\"schema\":" + quoted(schema) + ",\"schemaType\":\"" + schemaType + "\",\"id\":" + id + "}";
        responses.put(id, new Response(200, body));
    }

    /** Registers a raw response (status and body verbatim) for {@code id}. */
    void registerRaw(int id, int status, String body) {
        responses.put(id, new Response(status, body));
    }

    String baseUrl() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    int requestCount() {
        return requestCount.get();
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
