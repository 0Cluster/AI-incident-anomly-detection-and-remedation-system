package com.platform.operations;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.security.interfaces.ECPublicKey;
import java.security.spec.ECGenParameterSpec;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OidcAuthenticatorTest {
    private static final String ISSUER = "https://issuer.test";
    private static final String AUDIENCE = "operations-api";
    private static final String JWKS = "https://issuer.test/.well-known/jwks.json";
    private static final long NOW = 1_700_000_000L;

    private final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule())
            .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);

    static final class MutableClock extends Clock {
        Instant now = Instant.ofEpochSecond(NOW);

        void advance(long seconds) {
            now = now.plusSeconds(seconds);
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

    static final class FakeTransport implements OidcAuthenticator.JwksTransport {
        final AtomicInteger calls = new AtomicInteger();
        volatile byte[] document;
        volatile boolean failing;

        @Override
        public byte[] fetch(String uri) throws IOException {
            calls.incrementAndGet();
            if (failing) {
                throw new IOException("unreachable");
            }
            return document;
        }
    }

    private static String b64(byte[] bytes) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    private static byte[] fixed(BigInteger value) {
        byte[] bytes = value.toByteArray();
        if (bytes.length == 32) {
            return bytes;
        }
        byte[] result = new byte[32];
        int copy = Math.min(bytes.length, 32);
        System.arraycopy(bytes, bytes.length - copy, result, 32 - copy, copy);
        return result;
    }

    private String jwks(KeyPair pair, String kid) throws Exception {
        ECPublicKey publicKey = (ECPublicKey) pair.getPublic();
        Map<String, Object> key = new LinkedHashMap<>();
        key.put("kty", "EC");
        key.put("crv", "P-256");
        key.put("kid", kid);
        key.put("alg", "ES256");
        key.put("use", "sig");
        key.put("x", b64(fixed(publicKey.getW().getAffineX())));
        key.put("y", b64(fixed(publicKey.getW().getAffineY())));
        return mapper.writeValueAsString(Map.of("keys", List.of(key)));
    }

    private Map<String, Object> claims() {
        Map<String, Object> claims = new LinkedHashMap<>();
        claims.put("iss", ISSUER);
        claims.put("aud", AUDIENCE);
        claims.put("sub", "alice");
        claims.put("tenant_id", "tenant-a");
        claims.put("roles", List.of("operator", "viewer", "operator"));
        claims.put("exp", NOW + 600);
        claims.put("iat", NOW);
        return claims;
    }

    private String token(KeyPair pair, String kid, Map<String, Object> claims) throws Exception {
        String header = b64(mapper.writeValueAsBytes(Map.of("alg", "ES256", "kid", kid, "typ", "JWT")));
        String payload = b64(mapper.writeValueAsBytes(claims));
        Signature signer = Signature.getInstance("SHA256withECDSA");
        signer.initSign(pair.getPrivate());
        signer.update((header + "." + payload).getBytes(StandardCharsets.US_ASCII));
        return header + "." + payload + "." + b64(rawSignature(signer.sign()));
    }

    /** DER SEQUENCE{INTEGER r, INTEGER s} to the JWS r||s form. */
    private static byte[] rawSignature(byte[] der) {
        int offset = 2;
        if ((der[1] & 0x80) != 0) {
            offset += der[1] & 0x7f;
        }
        int rLength = der[offset + 1];
        byte[] r = Arrays.copyOfRange(der, offset + 2, offset + 2 + rLength);
        int sOffset = offset + 2 + rLength;
        int sLength = der[sOffset + 1];
        byte[] s = Arrays.copyOfRange(der, sOffset + 2, sOffset + 2 + sLength);
        byte[] raw = new byte[64];
        System.arraycopy(fixed(new BigInteger(r)), 0, raw, 0, 32);
        System.arraycopy(fixed(new BigInteger(s)), 0, raw, 32, 32);
        return raw;
    }

    private OidcAuthenticator authenticator(
            KeyPair pair, FakeTransport transport, MutableClock clock) throws Exception {
        transport.document = jwks(pair, "ec-1").getBytes(StandardCharsets.UTF_8);
        OidcAuthenticator.Config config = new OidcAuthenticator.Config(
                ISSUER, AUDIENCE, JWKS, "tenant_id", 30, 60, false);
        return new OidcAuthenticator(config, mapper, transport, clock);
    }

    @Test
    void validTokenYieldsPrincipalAndCachesJwks() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair pair = generator.generateKeyPair();
        FakeTransport transport = new FakeTransport();
        MutableClock clock = new MutableClock();
        OidcAuthenticator authenticator = authenticator(pair, transport, clock);
        String token = token(pair, "ec-1", claims());

        OidcAuthenticator.Principal principal = authenticator.authenticate("Bearer " + token);
        assertThat(principal.tenantId()).isEqualTo("tenant-a");
        assertThat(principal.subject()).isEqualTo("alice");
        assertThat(principal.roles()).containsExactly("operator", "viewer");

        authenticator.authenticate("Bearer " + token);
        assertThat(transport.calls).hasValue(1);
        assertThat(authenticator.cachedKeyCount()).isEqualTo(1);
    }

    @Test
    void expiryAudienceIssuerAndTamperingAreRejected() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair pair = generator.generateKeyPair();
        FakeTransport transport = new FakeTransport();
        MutableClock clock = new MutableClock();
        OidcAuthenticator authenticator = authenticator(pair, transport, clock);

        Map<String, Object> expired = claims();
        expired.put("exp", NOW - 100);
        assertCode(authenticator, token(pair, "ec-1", expired), "token_expired");

        Map<String, Object> wrongAudience = claims();
        wrongAudience.put("aud", List.of("other"));
        assertCode(authenticator, token(pair, "ec-1", wrongAudience), "token_audience_invalid");

        Map<String, Object> wrongIssuer = claims();
        wrongIssuer.put("iss", "https://evil.test");
        assertCode(authenticator, token(pair, "ec-1", wrongIssuer), "token_issuer_invalid");

        Map<String, Object> future = claims();
        future.put("nbf", NOW + 600);
        assertCode(authenticator, token(pair, "ec-1", future), "token_not_yet_valid");

        Map<String, Object> invalidTenant = claims();
        invalidTenant.put("tenant_id", "tenant with spaces");
        assertCode(authenticator, token(pair, "ec-1", invalidTenant), "token_claim_invalid");

        String token = token(pair, "ec-1", claims());
        String[] parts = token.split("\\.");
        Map<String, Object> changed = claims();
        changed.put("tenant_id", "tenant-b");
        String tampered = parts[0] + "." + b64(mapper.writeValueAsBytes(changed)) + "." + parts[2];
        assertCode(authenticator, tampered, "token_signature_invalid");
    }

    private void assertCode(OidcAuthenticator authenticator, String token, String code) {
        assertThatThrownBy(() -> authenticator.authenticate("Bearer " + token))
                .isInstanceOf(OidcAuthenticator.OidcException.class)
                .satisfies(error ->
                        assertThat(((OidcAuthenticator.OidcException) error).code()).isEqualTo(code));
    }

    @Test
    void malformedOversizedAndUnsupportedTokensAreRejected() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair pair = generator.generateKeyPair();
        FakeTransport transport = new FakeTransport();
        OidcAuthenticator authenticator = authenticator(pair, transport, new MutableClock());

        assertThatThrownBy(() -> authenticator.authenticate(null))
                .hasMessage("token_required");
        assertThatThrownBy(() -> authenticator.authenticate("Basic abc"))
                .hasMessage("token_malformed");
        assertThatThrownBy(() -> authenticator.authenticate("Bearer a.b"))
                .hasMessage("token_malformed");
        assertThatThrownBy(() -> authenticator.authenticate("Bearer " + "x".repeat(9_000)))
                .hasMessage("token_too_large");

        String header = b64(mapper.writeValueAsBytes(Map.of("alg", "none")));
        String payload = b64(mapper.writeValueAsBytes(claims()));
        assertThatThrownBy(() -> authenticator.authenticate("Bearer " + header + "." + payload + "."))
                .hasMessage("token_algorithm_unsupported");
    }

    @Test
    void rotationAndStaleWhileErrorPoliciesAreBounded() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair pair = generator.generateKeyPair();
        FakeTransport transport = new FakeTransport();
        MutableClock clock = new MutableClock();
        OidcAuthenticator.Config failClosed = new OidcAuthenticator.Config(
                ISSUER, AUDIENCE, JWKS, "tenant_id", 30, 60, false);
        transport.document = jwks(pair, "ec-1").getBytes(StandardCharsets.UTF_8);
        OidcAuthenticator closed = new OidcAuthenticator(failClosed, mapper, transport, clock);
        String known = token(pair, "ec-1", claims());
        closed.authenticate("Bearer " + known);

        clock.advance(120);
        transport.failing = true;
        assertThatThrownBy(() -> closed.authenticate("Bearer " + token(pair, "other", claims())))
                .hasMessage("jwks_unavailable");
        // The cached key still verifies.
        closed.authenticate("Bearer " + known);

        OidcAuthenticator.Config stale = new OidcAuthenticator.Config(
                ISSUER, AUDIENCE, JWKS, "tenant_id", 30, 60, true);
        MutableClock second = new MutableClock();
        FakeTransport transport2 = new FakeTransport();
        transport2.document = jwks(pair, "ec-1").getBytes(StandardCharsets.UTF_8);
        OidcAuthenticator staleVerifier = new OidcAuthenticator(stale, mapper, transport2, second);
        staleVerifier.authenticate("Bearer " + known);
        second.advance(120);
        transport2.failing = true;
        assertThatThrownBy(() -> staleVerifier.authenticate("Bearer " + token(pair, "other", claims())))
                .hasMessage("token_key_unknown");
        staleVerifier.authenticate("Bearer " + known);
    }

    @Test
    void derSignatureConversionIsStable() {
        byte[] raw = new byte[64];
        Arrays.fill(raw, 0, 32, (byte) 1);
        Arrays.fill(raw, 32, 64, (byte) 2);
        byte[] der = OidcAuthenticator.derSignature(raw);
        assertThat(der[0]).isEqualTo((byte) 0x30);
        assertThat(der).hasSize(70);
        assertThatThrownBy(() -> OidcAuthenticator.derSignature(new byte[63]))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void localJwksIssuerServesRotationAndRolesAreEnforced() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair first = generator.generateKeyPair();
        KeyPair second = generator.generateKeyPair();
        java.util.concurrent.atomic.AtomicReference<byte[]> document =
                new java.util.concurrent.atomic.AtomicReference<>(
                        jwks(first, "first").getBytes(StandardCharsets.UTF_8));
        com.sun.net.httpserver.HttpServer server =
                com.sun.net.httpserver.HttpServer.create(
                        new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/.well-known/jwks.json", exchange -> {
            byte[] body = document.get();
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            try (java.io.OutputStream output = exchange.getResponseBody()) {
                output.write(body);
            }
        });
        server.start();
        try {
            MutableClock clock = new MutableClock();
            OidcAuthenticator.Config config = new OidcAuthenticator.Config(
                    ISSUER, AUDIENCE,
                    "http://127.0.0.1:" + server.getAddress().getPort()
                            + "/.well-known/jwks.json",
                    "tenant_id", 30, 60, false);
            OidcAuthenticator authenticator = new OidcAuthenticator(
                    config, mapper, new OidcAuthenticator.HttpJwksTransport(), clock);

            String firstToken = token(first, "first", claims());
            OidcAuthenticator.Principal principal =
                    authenticator.authenticate("Bearer " + firstToken);
            assertThat(principal.hasRole("operator")).isTrue();
            assertThat(principal.hasAnyRole("viewer", "admin")).isTrue();
            principal.requireRole("operator");
            assertThatThrownBy(() -> principal.requireRole("admin"))
                    .isInstanceOf(OidcAuthenticator.OidcException.class)
                    .hasMessage("role_required");

            // Rotate the served document and force a refresh with a new kid.
            document.set(jwks(second, "second").getBytes(StandardCharsets.UTF_8));
            clock.advance(10);
            String secondToken = token(second, "second", claims());
            OidcAuthenticator.Principal rotated =
                    authenticator.authenticate("Bearer " + secondToken);
            assertThat(rotated.hasRole("operator")).isTrue();

            // The old key is no longer served, so an old token fails closed.
            clock.advance(10);
            assertThatThrownBy(() -> authenticator.authenticate("Bearer " + firstToken))
                    .hasMessage("token_key_unknown");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void httpApiTakesTenantAndOperatorFromTheToken() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair pair = generator.generateKeyPair();
        FakeTransport transport = new FakeTransport();
        MutableClock clock = new MutableClock();
        OidcAuthenticator authenticator = authenticator(pair, transport, clock);
        com.sun.net.httpserver.HttpServer server = new OpsHttpApi(
                mapper, new OpsService(mapper), authenticator).createServer(0);
        server.start();
        try (java.net.http.HttpClient client = java.net.http.HttpClient.newHttpClient()) {
            String base = "http://127.0.0.1:" + server.getAddress().getPort() + "/api/v1";
            java.net.http.HttpRequest unauthorized = java.net.http.HttpRequest
                    .newBuilder(java.net.URI.create(base + "/jobs")).GET().build();
            assertThat(client.send(unauthorized,
                    java.net.http.HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(401);

            String token = token(pair, "ec-1", claims());
            java.net.http.HttpRequest authorized = java.net.http.HttpRequest
                    .newBuilder(java.net.URI.create(base + "/jobs"))
                    .header("Authorization", "Bearer " + token).GET().build();
            java.net.http.HttpResponse<String> response = client.send(
                    authorized, java.net.http.HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).isEqualTo(200);
            assertThat(response.body()).contains("\"jobs\":[]");
        } finally {
            server.stop(0);
        }
    }
}
