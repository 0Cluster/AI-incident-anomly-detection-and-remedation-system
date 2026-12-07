package com.platform.operations;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigInteger;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.AlgorithmParameters;
import java.security.KeyFactory;
import java.security.PublicKey;
import java.security.Signature;
import java.security.spec.ECGenParameterSpec;
import java.security.spec.ECParameterSpec;
import java.security.spec.ECPoint;
import java.security.spec.ECPublicKeySpec;
import java.security.spec.RSAPublicKeySpec;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * OIDC/JWT bearer authentication for the operations facade.
 *
 * <p>Only RS256 and ES256 are accepted. The JWKS cache is bounded and has a
 * TTL, a minimum refresh interval, and a fail-closed default. This is a local
 * verifier: it does not implement a login flow, sessions, or token revocation.
 * The tenant and operator identity are taken from verified claims, never from
 * request headers.</p>
 */
public final class OidcAuthenticator {
    public static final int MAX_TOKEN_CHARS = 8 * 1024;
    public static final int MAX_JWKS_BYTES = 256 * 1024;
    public static final int MAX_KEYS = 32;
    public static final long MAX_LEEWAY_SECONDS = 300;
    private static final long MIN_REFRESH_SECONDS = 5;

    public record Principal(String tenantId, String subject, List<String> roles) {
        public Principal {
            roles = List.copyOf(roles);
        }

        /** Exact role match. Authorization remains a separate policy decision. */
        public boolean hasRole(String role) {
            return roles.contains(role);
        }

        public boolean hasAnyRole(String... candidates) {
            for (String candidate : candidates) {
                if (hasRole(candidate)) {
                    return true;
                }
            }
            return false;
        }

        /** Fail closed when the caller lacks an exact role. */
        public void requireRole(String role) throws OidcException {
            if (!hasRole(role)) {
                throw new OidcException("role_required");
            }
        }
    }

    public record Config(
            String issuer,
            String audience,
            String jwksUri,
            String tenantClaim,
            long leewaySeconds,
            long cacheTtlSeconds,
            boolean staleWhileError) {
        public Config {
            requireText(issuer, "issuer", 512);
            requireText(audience, "audience", 512);
            requireUrl(jwksUri);
            requireText(tenantClaim, "tenant_claim", 64);
            if (leewaySeconds < 0 || leewaySeconds > MAX_LEEWAY_SECONDS) {
                throw new IllegalArgumentException("leeway out of bounds");
            }
            if (cacheTtlSeconds < 1 || cacheTtlSeconds > 86_400) {
                throw new IllegalArgumentException("cache TTL out of bounds");
            }
        }
    }

    /** Test seam; production uses {@link HttpJwksTransport}. */
    public interface JwksTransport {
        byte[] fetch(String uri) throws IOException;
    }

    public static final class OidcException extends Exception {
        private final String code;

        public OidcException(String code) {
            super(code);
            this.code = code;
        }

        public String code() {
            return code;
        }
    }

    private record CachedKey(String kid, String algorithm, PublicKey key) {}

    private final Config config;
    private final ObjectMapper mapper;
    private final JwksTransport transport;
    private final Clock clock;
    private final List<CachedKey> keys = new ArrayList<>();
    private Instant fetchedAt;
    private Instant lastAttempt;

    public OidcAuthenticator(Config config, ObjectMapper mapper, JwksTransport transport, Clock clock) {
        this.config = config;
        this.mapper = mapper;
        this.transport = transport;
        this.clock = clock;
    }

    /** Build from OPS_OIDC_* variables; empty when OIDC is not configured. */
    public static Optional<OidcAuthenticator> fromEnvironment(ObjectMapper mapper) {
        String issuer = System.getenv("OPS_OIDC_ISSUER");
        String audience = System.getenv("OPS_OIDC_AUDIENCE");
        String jwks = System.getenv("OPS_OIDC_JWKS_URL");
        if (issuer == null || issuer.isBlank()) {
            return Optional.empty();
        }
        if (audience == null || audience.isBlank() || jwks == null || jwks.isBlank()) {
            throw new IllegalArgumentException("OIDC requires issuer, audience, and JWKS URL");
        }
        Config config = new Config(
                issuer.trim(),
                audience.trim(),
                jwks.trim(),
                env("OPS_OIDC_TENANT_CLAIM", "tenant_id"),
                number("OPS_OIDC_LEEWAY_SECONDS", 30),
                number("OPS_OIDC_CACHE_TTL_SECONDS", 300),
                Boolean.parseBoolean(env("OPS_OIDC_STALE_WHILE_ERROR", "false")));
        return Optional.of(new OidcAuthenticator(
                config, mapper, new HttpJwksTransport(), Clock.systemUTC()));
    }

    public Principal authenticate(String authorization) throws OidcException {
        if (authorization == null) {
            throw new OidcException("token_required");
        }
        if (!authorization.startsWith("Bearer ")) {
            throw new OidcException("token_malformed");
        }
        String token = authorization.substring("Bearer ".length()).trim();
        if (token.isEmpty()) {
            throw new OidcException("token_malformed");
        }
        if (token.length() > MAX_TOKEN_CHARS) {
            throw new OidcException("token_too_large");
        }
        String[] parts = token.split("\\.", -1);
        if (parts.length != 3) {
            throw new OidcException("token_malformed");
        }
        JsonNode header;
        JsonNode claims;
        byte[] signature;
        try {
            header = mapper.readTree(decode(parts[0]));
            claims = mapper.readTree(decode(parts[1]));
            signature = decode(parts[2]);
        } catch (IOException | IllegalArgumentException error) {
            throw new OidcException("token_malformed");
        }
        String algorithm = header.path("alg").asText("");
        if (!algorithm.equals("RS256") && !algorithm.equals("ES256")) {
            throw new OidcException("token_algorithm_unsupported");
        }
        String kid = header.hasNonNull("kid") ? header.get("kid").asText() : null;
        CachedKey key = lookup(kid, algorithm);
        if (key == null) {
            refresh(true);
            key = lookup(kid, algorithm);
            if (key == null) {
                throw new OidcException("token_key_unknown");
            }
        }
        verify(key, algorithm, (parts[0] + "." + parts[1]).getBytes(StandardCharsets.US_ASCII), signature);
        long now = clock.instant().getEpochSecond();
        if (!config.issuer().equals(claims.path("iss").asText(""))) {
            throw new OidcException("token_issuer_invalid");
        }
        if (!audienceMatches(claims.path("aud"))) {
            throw new OidcException("token_audience_invalid");
        }
        long expires = claims.path("exp").asLong(0);
        if (expires <= 0 || expires + config.leewaySeconds() <= now) {
            throw new OidcException("token_expired");
        }
        long notBefore = claims.path("nbf").asLong(0);
        if (notBefore > now + config.leewaySeconds()) {
            throw new OidcException("token_not_yet_valid");
        }
        String tenant = claims.path(config.tenantClaim()).asText("");
        requireTenant(tenant);
        String subject = claims.path("sub").asText("");
        if (subject.isEmpty() || subject.length() > 512) {
            throw new OidcException("token_claim_invalid");
        }
        return new Principal(tenant, subject, roles(claims.path("roles")));
    }

    int cachedKeyCount() {
        synchronized (this) {
            return keys.size();
        }
    }

    private CachedKey lookup(String kid, String algorithm) {
        synchronized (this) {
            CachedKey single = null;
            int matches = 0;
            for (CachedKey key : keys) {
                if (key.algorithm() != null && !key.algorithm().equals(algorithm)) {
                    continue;
                }
                if (kid != null && kid.equals(key.kid())) {
                    return key;
                }
                if (kid == null) {
                    single = key;
                    matches++;
                }
            }
            return kid == null && matches == 1 ? single : null;
        }
    }

    private void refresh(boolean force) throws OidcException {
        Instant now = clock.instant();
        synchronized (this) {
            boolean fresh = fetchedAt != null
                    && now.isBefore(fetchedAt.plusSeconds(config.cacheTtlSeconds()));
            if (!force && fresh) {
                return;
            }
            if (lastAttempt != null
                    && now.isBefore(lastAttempt.plusSeconds(MIN_REFRESH_SECONDS))) {
                if (keys.isEmpty()) {
                    throw new OidcException("jwks_unavailable");
                }
                return;
            }
            lastAttempt = now;
        }
        List<CachedKey> parsed;
        try {
            parsed = parseJwks(transport.fetch(config.jwksUri()));
        } catch (IOException | RuntimeException error) {
            if (config.staleWhileError() && cachedKeyCount() > 0) {
                return;
            }
            throw new OidcException("jwks_unavailable");
        }
        synchronized (this) {
            keys.clear();
            keys.addAll(parsed);
            fetchedAt = clock.instant();
        }
    }

    private List<CachedKey> parseJwks(byte[] document) {
        if (document.length > MAX_JWKS_BYTES) {
            throw new IllegalArgumentException("jwks_too_large");
        }
        try {
            JsonNode root = mapper.readTree(document);
            JsonNode entries = root.path("keys");
            if (!entries.isArray()) {
                throw new IllegalArgumentException("jwks_invalid");
            }
            List<CachedKey> result = new ArrayList<>();
            for (JsonNode entry : entries) {
                if (result.size() >= MAX_KEYS) {
                    break;
                }
                if (entry.path("use").isTextual() && !entry.get("use").asText().equals("sig")) {
                    continue;
                }
                String algorithm = entry.path("alg").isTextual() ? entry.get("alg").asText() : null;
                if (algorithm != null && !algorithm.equals("RS256") && !algorithm.equals("ES256")) {
                    continue;
                }
                String kid = entry.path("kid").isTextual() ? entry.get("kid").asText() : null;
                PublicKey key = null;
                if ("RSA".equals(entry.path("kty").asText())) {
                    key = rsaKey(entry);
                } else if ("EC".equals(entry.path("kty").asText())
                        && "P-256".equals(entry.path("crv").asText())) {
                    key = ecKey(entry);
                }
                if (key != null) {
                    result.add(new CachedKey(kid, algorithm, key));
                }
            }
            if (result.isEmpty()) {
                throw new IllegalArgumentException("jwks_invalid");
            }
            return result;
        } catch (IOException error) {
            throw new IllegalArgumentException("jwks_invalid", error);
        }
    }

    private static PublicKey rsaKey(JsonNode entry) {
        try {
            BigInteger n = new BigInteger(1, decode(entry.path("n").asText()));
            BigInteger e = new BigInteger(1, decode(entry.path("e").asText()));
            return KeyFactory.getInstance("RSA").generatePublic(new RSAPublicKeySpec(n, e));
        } catch (Exception error) {
            return null;
        }
    }

    private static PublicKey ecKey(JsonNode entry) {
        try {
            byte[] x = decode(entry.path("x").asText());
            byte[] y = decode(entry.path("y").asText());
            if (x.length != 32 || y.length != 32) {
                return null;
            }
            AlgorithmParameters parameters = AlgorithmParameters.getInstance("EC");
            parameters.init(new ECGenParameterSpec("secp256r1"));
            ECParameterSpec spec = parameters.getParameterSpec(ECParameterSpec.class);
            ECPoint point = new ECPoint(new BigInteger(1, x), new BigInteger(1, y));
            return KeyFactory.getInstance("EC").generatePublic(new ECPublicKeySpec(point, spec));
        } catch (Exception error) {
            return null;
        }
    }

    private static void verify(CachedKey key, String algorithm, byte[] message, byte[] signature)
            throws OidcException {
        try {
            Signature verifier = Signature.getInstance(
                    algorithm.equals("RS256") ? "SHA256withRSA" : "SHA256withECDSA");
            verifier.initVerify(key.key());
            verifier.update(message);
            byte[] encoded = algorithm.equals("RS256") ? signature : derSignature(signature);
            if (!verifier.verify(encoded)) {
                throw new OidcException("token_signature_invalid");
            }
        } catch (OidcException error) {
            throw error;
        } catch (Exception error) {
            throw new OidcException("token_signature_invalid");
        }
    }

    /** Convert the 64-byte JWS r||s form to the DER sequence Java expects. */
    static byte[] derSignature(byte[] raw) {
        if (raw.length != 64) {
            throw new IllegalArgumentException("ecdsa_signature_length");
        }
        BigInteger r = new BigInteger(1, Arrays.copyOfRange(raw, 0, 32));
        BigInteger s = new BigInteger(1, Arrays.copyOfRange(raw, 32, 64));
        byte[] rBytes = integer(r);
        byte[] sBytes = integer(s);
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        body.writeBytes(rBytes);
        body.writeBytes(sBytes);
        byte[] content = body.toByteArray();
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        output.write(0x30);
        output.writeBytes(length(content.length));
        output.writeBytes(content);
        return output.toByteArray();
    }

    private static byte[] integer(BigInteger value) {
        byte[] bytes = value.toByteArray();
        return concat(new byte[] {0x02, (byte) bytes.length}, bytes);
    }

    private static byte[] concat(byte[] first, byte[] second) {
        byte[] result = Arrays.copyOf(first, first.length + second.length);
        System.arraycopy(second, 0, result, first.length, second.length);
        return result;
    }

    private static byte[] length(int value) {
        if (value < 0x80) {
            return new byte[] {(byte) value};
        }
        if (value <= 0xFF) {
            return new byte[] {(byte) 0x81, (byte) value};
        }
        return new byte[] {(byte) 0x82, (byte) (value >> 8), (byte) value};
    }

    private boolean audienceMatches(JsonNode audience) {
        if (audience.isTextual()) {
            return config.audience().equals(audience.asText());
        }
        if (audience.isArray()) {
            for (JsonNode entry : audience) {
                if (entry.isTextual() && config.audience().equals(entry.asText())) {
                    return true;
                }
            }
        }
        return false;
    }

    private static List<String> roles(JsonNode node) throws OidcException {
        List<String> roles = new ArrayList<>();
        if (node.isMissingNode() || node.isNull()) {
            return roles;
        }
        if (node.isTextual()) {
            for (String role : node.asText().split("\\s+")) {
                addRole(roles, role);
            }
            return roles;
        }
        if (!node.isArray()) {
            throw new OidcException("token_claim_invalid");
        }
        for (JsonNode entry : node) {
            if (!entry.isTextual()) {
                throw new OidcException("token_claim_invalid");
            }
            addRole(roles, entry.asText());
            if (roles.size() >= 64) {
                break;
            }
        }
        return roles;
    }

    private static void addRole(List<String> roles, String role) throws OidcException {
        if (role.isEmpty() || role.length() > 128) {
            throw new OidcException("token_claim_invalid");
        }
        if (!roles.contains(role)) {
            roles.add(role);
        }
    }

    private static void requireTenant(String tenant) throws OidcException {
        if (tenant.isEmpty() || tenant.length() > 128
                || !tenant.chars().allMatch(character -> (character >= 'a' && character <= 'z')
                        || (character >= 'A' && character <= 'Z')
                        || (character >= '0' && character <= '9')
                        || "._:-".indexOf(character) >= 0)) {
            throw new OidcException("token_claim_invalid");
        }
    }

    private static byte[] decode(String value) {
        return Base64.getUrlDecoder().decode(value);
    }

    private static void requireText(String value, String field, int max) {
        if (value == null || value.isBlank() || value.length() > max
                || value.chars().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("invalid " + field);
        }
    }

    private static void requireUrl(String value) {
        requireText(value, "jwks_uri", 512);
        String scheme = URI.create(value).getScheme();
        if (scheme == null || !(scheme.equals("https") || scheme.equals("http"))) {
            throw new IllegalArgumentException("invalid jwks_uri");
        }
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value.trim();
    }

    private static long number(String name, long fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : Long.parseLong(value.trim());
    }

    /** Bounded HTTP JWKS transport. */
    public static final class HttpJwksTransport implements JwksTransport {
        private final HttpClient client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(3))
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();

        @Override
        public byte[] fetch(String uri) throws IOException {
            HttpRequest request = HttpRequest.newBuilder(URI.create(uri))
                    .timeout(Duration.ofSeconds(5))
                    .header("Accept", "application/json")
                    .GET()
                    .build();
            try {
                HttpResponse<InputStream> response = client.send(
                        request, HttpResponse.BodyHandlers.ofInputStream());
                if (response.statusCode() != 200) {
                    throw new IOException("jwks status " + response.statusCode());
                }
                try (InputStream input = response.body()) {
                    byte[] bytes = input.readNBytes(MAX_JWKS_BYTES + 1);
                    if (bytes.length > MAX_JWKS_BYTES) {
                        throw new IOException("jwks too large");
                    }
                    return bytes;
                }
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                throw new IOException("jwks interrupted", error);
            }
        }
    }

    @Override
    public String toString() {
        return "OidcAuthenticator[issuer=" + config.issuer()
                + ", audience=" + config.audience()
                + ", keys=" + cachedKeyCount()
                + ", algorithms=[RS256, ES256]]";
    }
}
