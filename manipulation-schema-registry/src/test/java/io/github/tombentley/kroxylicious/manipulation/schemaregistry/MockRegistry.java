/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schemaregistry;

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
    private final AtomicInteger requestCount = new AtomicInteger();
    private final List<String> authorizationHeaders = new CopyOnWriteArrayList<>();
    private final Map<Integer, Response> responses = new ConcurrentHashMap<>();

    private MockRegistry() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/schemas/ids/", exchange -> {
            requestCount.incrementAndGet();
            authorizationHeaders.add(exchange.getRequestHeaders().getFirst("Authorization"));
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
            if (response.delayMillis() > 0) {
                try {
                    Thread.sleep(response.delayMillis());
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
            try {
                send(exchange, response.status(), response.body());
            }
            catch (IOException e) {
                // the client gave up waiting (its request timeout fired); nothing to do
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

    void register(int id, String schema, String schemaType) {
        String body = schemaType == null
                ? "{\"schema\":" + quoted(schema) + ",\"id\":" + id + "}"
                : "{\"schema\":" + quoted(schema) + ",\"schemaType\":\"" + schemaType + "\",\"id\":" + id + "}";
        responses.put(id, new Response(200, body, 0));
    }

    void registerRaw(int id, int status, String body) {
        responses.put(id, new Response(status, body, 0));
    }

    /**
     * Registers a schema whose response is sent only after {@code delayMillis} have elapsed — for driving a
     * client whose request timeout is shorter than the delay. The delayed response either fails silently
     * (the client is already gone) or is written to a closed channel; neither fails the test.
     */
    void registerHang(int id, long delayMillis) {
        responses.put(id, new Response(200, "{}", delayMillis));
    }

    String baseUrl() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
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

    private record Response(int status, String body, long delayMillis) {}
}
