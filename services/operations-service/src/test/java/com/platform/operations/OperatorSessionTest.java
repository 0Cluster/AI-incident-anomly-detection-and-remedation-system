package com.platform.operations;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OperatorSessionTest {
    private static final Instant NOW = Instant.parse("2026-12-06T10:00:00Z");

    static final class MutableClock extends Clock {
        Instant now = NOW;

        void advance(Duration duration) {
            now = now.plus(duration);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }

    private final ObjectMapper mapper = new ObjectMapper()
            .registerModule(new com.fasterxml.jackson.datatype.jsr310.JavaTimeModule())
            .setPropertyNamingStrategy(
                    com.fasterxml.jackson.databind.PropertyNamingStrategies.SNAKE_CASE);
    private final MutableClock clock = new MutableClock();
    private final List<String> tokenRequests = new CopyOnWriteArrayList<>();
    private final AtomicInteger tokenStatus = new AtomicInteger(200);
    private final AtomicInteger tokenBodyBytes = new AtomicInteger(0);
    private HttpServer tokenServer;
    private OperatorSession session;

    @BeforeEach
    void start() throws Exception {
        tokenServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        tokenServer.createContext("/token", exchange -> {
            String form = new String(exchange.getRequestBody().readAllBytes(),
                    StandardCharsets.UTF_8);
            tokenRequests.add(form);
            if (tokenBodyBytes.get() > 0) {
                exchange.sendResponseHeaders(tokenStatus.get(), tokenBodyBytes.get());
                try (var output = exchange.getResponseBody()) {
                    output.write(new byte[tokenBodyBytes.get()]);
                }
                return;
            }
            String payload = Base64.getUrlEncoder().withoutPadding().encodeToString(
                    mapper.writeValueAsBytes(Map.of("nonce", lastNonce)));
            String idToken = "header." + payload + ".signature";
            byte[] body = mapper.writeValueAsBytes(Map.of("id_token", idToken));
            exchange.sendResponseHeaders(tokenStatus.get(), body.length);
            try (var output = exchange.getResponseBody()) {
                output.write(body);
            }
        });
        tokenServer.start();
        OperatorSession.Config config = new OperatorSession.Config(
                "https://issuer.test/authorize",
                "http://127.0.0.1:" + tokenServer.getAddress().getPort() + "/token",
                "client-1",
                "secret",
                "http://127.0.0.1:7444/oidc/callback",
                "openid",
                Duration.ofHours(8),
                Duration.ofMinutes(30));
        session = new OperatorSession(
                config,
                idToken -> new OidcAuthenticator.Principal(
                        "tenant-a", "operator-1", List.of("operator")),
                mapper,
                clock);
    }

    @AfterEach
    void stop() {
        tokenServer.stop(0);
    }

    /** The stub token endpoint echoes the nonce of the latest login. */
    private volatile String lastNonce = "missing";

    private OperatorSession.LoginStart begin() {
        OperatorSession.LoginStart start = session.beginLogin();
        lastNonce = query(URI.create(start.location()), "nonce");
        return start;
    }

    @Test
    void loginExchangesCodeWithPkceAndCreatesAUsableSession() throws Exception {
        OperatorSession.LoginStart start = begin();
        URI authorization = URI.create(start.location());
        assertThat(authorization.getHost()).isEqualTo("issuer.test");
        assertThat(start.location()).contains("code_challenge_method=S256");
        String state = query(authorization, "state");
        String challenge = query(authorization, "code_challenge");

        OperatorSession.LoginResult result = session.completeLogin("code-1", state);
        assertThat(result.identity().tenantId()).isEqualTo("tenant-a");
        assertThat(result.identity().subject()).isEqualTo("operator-1");
        assertThat(result.identity().csrfToken()).hasSize(64);
        assertThat(result.setCookie())
                .startsWith(OperatorSession.SESSION_COOKIE + "=")
                .contains("HttpOnly")
                .contains("SameSite=Lax")
                .doesNotContain("Secure");

        // PKCE: S256(verifier) equals the challenge from the authorization URL.
        String form = tokenRequests.get(0);
        String verifier = formValue(form, "code_verifier");
        String computed = Base64.getUrlEncoder().withoutPadding().encodeToString(
                MessageDigest.getInstance("SHA-256").digest(verifier.getBytes(StandardCharsets.US_ASCII)));
        assertThat(computed).isEqualTo(challenge);
        assertThat(formValue(form, "redirect_uri")).isEqualTo("http://127.0.0.1:7444/oidc/callback");

        String cookie = result.setCookie().split(";")[0];
        Optional<OperatorSession.Identity> identity = session.lookup(cookie);
        assertThat(identity).isPresent();
        assertThat(identity.get().csrfToken()).isEqualTo(result.identity().csrfToken());
        assertThat(OperatorSession.csrfMatches(identity.get(), identity.get().csrfToken()))
                .isTrue();
        assertThat(OperatorSession.csrfMatches(identity.get(), "0".repeat(64))).isFalse();
        assertThat(OperatorSession.csrfMatches(identity.get(), null)).isFalse();
        assertThat(OperatorSession.csrfMatches(identity.get(), "x".repeat(300))).isFalse();

        // A state is single-use.
        assertThatThrownBy(() -> session.completeLogin("code-1", state))
                .isInstanceOf(OperatorSession.LoginException.class)
                .hasMessage("login_state_invalid");

        session.logout(cookie);
        assertThat(session.lookup(cookie)).isEmpty();
    }

    @Test
    void sessionsExpireOnIdleAndAbsoluteDeadlines() throws Exception {
        OperatorSession.LoginResult first = session.completeLogin("code-1", stateOf(begin()));
        String cookie = first.setCookie().split(";")[0];
        clock.advance(Duration.ofMinutes(20));
        assertThat(session.lookup(cookie)).isPresent();
        clock.advance(Duration.ofMinutes(31));
        assertThat(session.lookup(cookie)).isEmpty();

        OperatorSession.LoginResult second = session.completeLogin("code-1", stateOf(begin()));
        String longLived = second.setCookie().split(";")[0];
        for (int index = 0; index < 8 * 4; index++) {
            clock.advance(Duration.ofMinutes(20));
            session.lookup(longLived);
        }
        // Absolute expiry wins even with constant activity.
        assertThat(session.lookup(longLived)).isEmpty();
    }

    @Test
    void pendingStatesExpireAndInvalidInputsAreRejected() {
        String state = stateOf(begin());
        clock.advance(Duration.ofMinutes(11));
        assertThatThrownBy(() -> session.completeLogin("code-1", state))
                .hasMessage("login_state_invalid");
        assertThatThrownBy(() -> session.completeLogin("", state))
                .hasMessage("login_invalid");
        assertThatThrownBy(() -> session.completeLogin("code-1", null))
                .hasMessage("login_invalid");
        assertThatThrownBy(() -> session.completeLogin("code-1", "unknown-state"))
                .hasMessage("login_state_invalid");
    }

    @Test
    void tokenEndpointFailuresAndOversizedResponsesAreRejected() {
        tokenStatus.set(400);
        assertThatThrownBy(() -> session.completeLogin("code-1", stateOf(begin())))
                .hasMessage("login_token_exchange_failed");

        tokenStatus.set(200);
        tokenBodyBytes.set(OperatorSession.MAX_TOKEN_RESPONSE_BYTES + 1);
        assertThatThrownBy(() -> session.completeLogin("code-1", stateOf(begin())))
                .hasMessage("login_token_exchange_failed");
    }

    @Test
    void cookieParsingIsStrictAndBounded() {
        assertThat(session.lookup(null)).isEmpty();
        assertThat(session.lookup("other=1")).isEmpty();
        assertThat(session.lookup(OperatorSession.SESSION_COOKIE + "=short")).isEmpty();
        assertThat(session.lookup(OperatorSession.SESSION_COOKIE + "=" + "z".repeat(64))).isEmpty();
        assertThat(session.lookup("x".repeat(OperatorSession.MAX_COOKIE_HEADER_CHARS + 1))).isEmpty();
    }

    @Test
    void configurationIsValidated() {
        assertThatThrownBy(() -> new OperatorSession.Config(
                "not-a-url", "http://token", "id", null, "http://callback", "openid",
                Duration.ofHours(1), Duration.ofMinutes(5)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new OperatorSession.Config(
                "https://authorize", "http://token", "id", null, "http://callback", "openid",
                Duration.ofHours(1), Duration.ofHours(2)))
                .isInstanceOf(IllegalArgumentException.class);
        OperatorSession.Config secure = new OperatorSession.Config(
                "https://authorize", "https://token", "id", null, "https://callback", "openid",
                Duration.ofHours(1), Duration.ofMinutes(5));
        assertThat(secure.secureCookies()).isTrue();
    }

    @Test
    void httpFacadeAcceptsSessionAuthAndRequiresCsrfForMutations() throws Exception {
        com.sun.net.httpserver.HttpServer server = new OpsHttpApi(
                mapper, new OpsService(mapper), null, null, null, session).createServer(0);
        server.start();
        try (java.net.http.HttpClient client = java.net.http.HttpClient.newHttpClient()) {
            String base = "http://127.0.0.1:" + server.getAddress().getPort();

            java.net.http.HttpResponse<String> login = client.send(
                    java.net.http.HttpRequest.newBuilder(URI.create(base + "/login")).GET().build(),
                    java.net.http.HttpResponse.BodyHandlers.ofString());
            assertThat(login.statusCode()).isEqualTo(302);
            String authorization = login.headers().firstValue("location").orElse("");
            assertThat(authorization).startsWith("https://issuer.test/authorize?");
            lastNonce = query(URI.create(authorization), "nonce");
            String state = query(URI.create(authorization), "state");

            java.net.http.HttpResponse<String> callback = client.send(
                    java.net.http.HttpRequest.newBuilder(URI.create(
                            base + "/oidc/callback?code=code-1&state=" + state)).GET().build(),
                    java.net.http.HttpResponse.BodyHandlers.ofString());
            assertThat(callback.statusCode()).isEqualTo(302);
            String cookie = callback.headers().firstValue("set-cookie").orElse("").split(";")[0];
            assertThat(cookie).startsWith(OperatorSession.SESSION_COOKIE + "=");

            java.net.http.HttpResponse<String> sessionInfo = client.send(
                    java.net.http.HttpRequest.newBuilder(URI.create(base + "/api/v1/session"))
                            .header("Cookie", cookie).GET().build(),
                    java.net.http.HttpResponse.BodyHandlers.ofString());
            assertThat(sessionInfo.statusCode()).isEqualTo(200);
            String csrf = mapper.readTree(sessionInfo.body()).path("csrf_token").asText();
            assertThat(csrf).hasSize(64);
            assertThat(sessionInfo.body()).contains("\"tenant_id\":\"tenant-a\"");

            // No cookie -> 401; cookie without CSRF on a mutation -> 403.
            assertThat(client.send(
                    java.net.http.HttpRequest.newBuilder(URI.create(base + "/api/v1/jobs"))
                            .GET().build(),
                    java.net.http.HttpResponse.BodyHandlers.ofString()).statusCode())
                    .isEqualTo(401);
            String job = mapper.writeValueAsString(Map.of(
                    "host_id", "host-1",
                    "agent_id", "agent-1",
                    "operation_id", "host.uptime.inspect",
                    "operation_version", 1,
                    "parameter_hash",
                    "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a",
                    "playbook_version", 1,
                    "proposer", "operator-console"));
            java.net.http.HttpResponse<String> noCsrf = client.send(
                    java.net.http.HttpRequest.newBuilder(URI.create(base + "/api/v1/jobs"))
                            .header("Cookie", cookie)
                            .header("Content-Type", "application/json")
                            .POST(java.net.http.HttpRequest.BodyPublishers.ofString(job)).build(),
                    java.net.http.HttpResponse.BodyHandlers.ofString());
            assertThat(noCsrf.statusCode()).isEqualTo(403);
            assertThat(noCsrf.body()).contains("csrf_invalid");

            java.net.http.HttpResponse<String> submitted = client.send(
                    java.net.http.HttpRequest.newBuilder(URI.create(base + "/api/v1/jobs"))
                            .header("Cookie", cookie)
                            .header(OperatorSession.CSRF_HEADER, csrf)
                            .header("Content-Type", "application/json")
                            .POST(java.net.http.HttpRequest.BodyPublishers.ofString(job)).build(),
                    java.net.http.HttpResponse.BodyHandlers.ofString());
            assertThat(submitted.statusCode()).isEqualTo(201);

            java.net.http.HttpResponse<String> logout = client.send(
                    java.net.http.HttpRequest.newBuilder(URI.create(base + "/api/v1/logout"))
                            .header("Cookie", cookie)
                            .header(OperatorSession.CSRF_HEADER, csrf)
                            .POST(java.net.http.HttpRequest.BodyPublishers.noBody()).build(),
                    java.net.http.HttpResponse.BodyHandlers.ofString());
            assertThat(logout.statusCode()).isEqualTo(200);
            assertThat(session.lookup(cookie)).isEmpty();
        } finally {
            server.stop(0);
        }
    }

    private static String stateOf(OperatorSession.LoginStart start) {
        return query(URI.create(start.location()), "state");
    }

    private static String query(URI uri, String name) {
        for (String pair : uri.getRawQuery().split("&")) {
            String[] entry = pair.split("=", 2);
            if (entry.length == 2 && entry[0].equals(name)) {
                return java.net.URLDecoder.decode(entry[1], StandardCharsets.UTF_8);
            }
        }
        return null;
    }

    private static String formValue(String form, String name) {
        for (String pair : form.split("&")) {
            String[] entry = pair.split("=", 2);
            if (entry.length == 2 && entry[0].equals(name)) {
                return java.net.URLDecoder.decode(entry[1], StandardCharsets.UTF_8);
            }
        }
        return null;
    }
}
