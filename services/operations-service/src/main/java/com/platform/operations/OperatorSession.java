package com.platform.operations;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Optional;

/**
 * Operator web sessions for the console: OIDC authorization-code flow with
 * PKCE, a bounded in-memory session table, and double-submit CSRF tokens.
 *
 * <p>Session cookies are `HttpOnly; SameSite=Lax; Path=/` and `Secure` when the
 * redirect URI is HTTPS. Sessions have an absolute and an idle expiry, and the
 * table is bounded with oldest-first eviction. Pending login states are
 * single-use, bounded, and expire quickly. The id token is verified with the
 * same bounded {@link OidcAuthenticator} used for bearer tokens; its `nonce`
 * claim is checked against the authorization request.</p>
 *
 * <p>This is local session handling, not a production identity provider. No
 * refresh tokens are stored, and sessions are lost on restart.</p>
 */
public final class OperatorSession {
    public static final String SESSION_COOKIE = "ops_session";
    public static final String CSRF_HEADER = "X-CSRF-Token";
    public static final int MAX_SESSIONS = 10_000;
    public static final int MAX_PENDING = 1_024;
    public static final int MAX_COOKIE_HEADER_CHARS = 8 * 1024;
    public static final int MAX_TOKEN_RESPONSE_BYTES = 256 * 1024;
    private static final Duration PENDING_TTL = Duration.ofMinutes(10);
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final HexFormat HEX = HexFormat.of();

    public record Config(
            String authorizationUrl,
            String tokenUrl,
            String clientId,
            String clientSecret,
            String redirectUri,
            String scopes,
            Duration absoluteTtl,
            Duration idleTtl) {
        public Config {
            requireUrl(authorizationUrl, "authorization_url");
            requireUrl(tokenUrl, "token_url");
            requireUrl(redirectUri, "redirect_uri");
            requireText(clientId, "client_id", 256);
            if (clientSecret != null) {
                requireText(clientSecret, "client_secret", 512);
            }
            requireText(scopes, "scopes", 512);
            if (absoluteTtl.isNegative() || absoluteTtl.isZero()
                    || absoluteTtl.compareTo(Duration.ofHours(24)) > 0) {
                throw new IllegalArgumentException("absolute ttl out of bounds");
            }
            if (idleTtl.isNegative() || idleTtl.isZero()
                    || idleTtl.compareTo(absoluteTtl) > 0) {
                throw new IllegalArgumentException("idle ttl out of bounds");
            }
        }

        public boolean secureCookies() {
            return redirectUri.startsWith("https://");
        }
    }

    public record Identity(String tenantId, String subject, String csrfToken) {
        public Identity {
            if (tenantId == null || tenantId.isBlank() || subject == null || subject.isBlank()
                    || csrfToken == null || csrfToken.length() != 64) {
                throw new IllegalArgumentException("invalid identity");
            }
        }
    }

    public record LoginStart(String location) {}

    public record LoginResult(Identity identity, String setCookie) {}

    public static final class LoginException extends Exception {
        private final String code;

        public LoginException(String code) {
            super(code);
            this.code = code;
        }

        public String code() {
            return code;
        }
    }

    /** Verifies an id token and returns the claimed tenant and subject. */
    public interface IdTokenVerifier {
        OidcAuthenticator.Principal verify(String idToken) throws OidcAuthenticator.OidcException;
    }

    private record Pending(String verifier, String nonce, Instant createdAt) {}

    private static final class Session {
        final Identity identity;
        final Instant createdAt;
        Instant lastSeen;

        Session(Identity identity, Instant now) {
            this.identity = identity;
            this.createdAt = now;
            this.lastSeen = now;
        }

        boolean expired(Instant now, Config config) {
            return now.isAfter(createdAt.plus(config.absoluteTtl()))
                    || now.isAfter(lastSeen.plus(config.idleTtl()));
        }
    }

    private final Config config;
    private final IdTokenVerifier verifier;
    private final ObjectMapper mapper;
    private final Clock clock;
    private final HttpClient client;
    private final LinkedHashMap<String, Pending> pending = new LinkedHashMap<>();
    private final LinkedHashMap<String, Session> sessions = new LinkedHashMap<>();

    public OperatorSession(
            Config config,
            IdTokenVerifier verifier,
            ObjectMapper mapper,
            Clock clock) {
        this.config = config;
        this.verifier = verifier;
        this.mapper = mapper;
        this.clock = clock;
        this.client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(3))
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
    }

    /** Build from OPS_OIDC_* variables when an authorization endpoint is set. */
    public static Optional<OperatorSession> fromEnvironment(
            ObjectMapper mapper,
            OidcAuthenticator verifier) {
        String authorizationUrl = System.getenv("OPS_OIDC_AUTHORIZATION_URL");
        if (authorizationUrl == null || authorizationUrl.isBlank()) {
            return Optional.empty();
        }
        String tokenUrl = env("OPS_OIDC_TOKEN_URL");
        String clientId = env("OPS_OIDC_CLIENT_ID");
        String redirectUri = env("OPS_OIDC_REDIRECT_URI");
        if (tokenUrl == null || clientId == null || redirectUri == null) {
            throw new IllegalArgumentException(
                    "OIDC login requires token URL, client id, and redirect URI");
        }
        Config config = new Config(
                authorizationUrl.trim(),
                tokenUrl,
                clientId,
                System.getenv("OPS_OIDC_CLIENT_SECRET"),
                redirectUri,
                envOr("OPS_OIDC_SCOPES", "openid profile email"),
                Duration.ofHours(8),
                Duration.ofMinutes(30));
        return Optional.of(new OperatorSession(
                config,
                idToken -> verifier.authenticate("Bearer " + idToken),
                mapper,
                Clock.systemUTC()));
    }

    public Config config() {
        return config;
    }

    /** Begin a login: returns the authorization URL with state, nonce, and PKCE. */
    public synchronized LoginStart beginLogin() {
        Instant now = clock.instant();
        pending.values().removeIf(entry -> now.isAfter(entry.createdAt().plus(PENDING_TTL)));
        while (pending.size() >= MAX_PENDING) {
            Iterator<String> iterator = pending.keySet().iterator();
            if (iterator.hasNext()) {
                iterator.next();
                iterator.remove();
            }
        }
        String state = randomHex(16);
        String nonce = randomHex(16);
        String verifier = base64Url(random(32));
        pending.put(state, new Pending(verifier, nonce, now));
        String challenge = base64Url(sha256(verifier.getBytes(StandardCharsets.US_ASCII)));
        String separator = config.authorizationUrl().contains("?") ? "&" : "?";
        String location = config.authorizationUrl()
                + separator
                + "response_type=code"
                + "&client_id=" + encode(config.clientId())
                + "&redirect_uri=" + encode(config.redirectUri())
                + "&scope=" + encode(config.scopes())
                + "&state=" + state
                + "&nonce=" + nonce
                + "&code_challenge=" + challenge
                + "&code_challenge_method=S256";
        return new LoginStart(location);
    }

    /**
     * Finish a login: the state must be known, unused, and fresh; the token
     * endpoint must return a verifiable id token with the expected nonce.
     */
    public LoginResult completeLogin(String code, String state) throws LoginException {
        if (code == null || code.isEmpty() || code.length() > 4_096
                || state == null || state.length() > 128) {
            throw new LoginException("login_invalid");
        }
        Pending request;
        synchronized (this) {
            request = pending.remove(state);
            if (request == null || clock.instant().isAfter(request.createdAt().plus(PENDING_TTL))) {
                throw new LoginException("login_state_invalid");
            }
        }
        String idToken = exchange(code, request.verifier());
        OidcAuthenticator.Principal principal;
        try {
            principal = verifier.verify(idToken);
        } catch (OidcAuthenticator.OidcException error) {
            throw new LoginException(error.code());
        }
        String nonce = claim(idToken, "nonce");
        if (!request.nonce().equals(nonce)) {
            throw new LoginException("login_nonce_mismatch");
        }
        Identity identity = new Identity(
                principal.tenantId(), principal.subject(), randomHex(32));
        synchronized (this) {
            Instant now = clock.instant();
            sessions.values().removeIf(session -> session.expired(now, config));
            while (sessions.size() >= MAX_SESSIONS) {
                Iterator<String> iterator = sessions.keySet().iterator();
                if (iterator.hasNext()) {
                    iterator.next();
                    iterator.remove();
                }
            }
            String sessionId = randomHex(32);
            sessions.put(sessionId, new Session(identity, now));
            return new LoginResult(identity, setCookie(sessionId));
        }
    }

    /** Resolve a session cookie, sliding its idle expiry. */
    public synchronized Optional<Identity> lookup(String cookieHeader) {
        Optional<String> sessionId = sessionIdFromCookie(cookieHeader);
        if (sessionId.isEmpty()) {
            return Optional.empty();
        }
        Instant now = clock.instant();
        Session session = sessions.get(sessionId.get());
        if (session == null) {
            return Optional.empty();
        }
        if (session.expired(now, config)) {
            sessions.remove(sessionId.get());
            return Optional.empty();
        }
        session.lastSeen = now;
        return Optional.of(session.identity);
    }

    public synchronized void logout(String cookieHeader) {
        sessionIdFromCookie(cookieHeader).ifPresent(sessions::remove);
    }

    /** Constant-time CSRF comparison. */
    public static boolean csrfMatches(Identity identity, String header) {
        if (header == null || header.isEmpty() || header.length() > 256) {
            return false;
        }
        return MessageDigest.isEqual(
                identity.csrfToken().getBytes(StandardCharsets.US_ASCII),
                header.getBytes(StandardCharsets.US_ASCII));
    }

    /** The Set-Cookie value that clears the session. */
    public String clearCookie() {
        return SESSION_COOKIE + "=; Path=/; Max-Age=0; HttpOnly; SameSite=Lax"
                + (config.secureCookies() ? "; Secure" : "");
    }

    private String setCookie(String sessionId) {
        return SESSION_COOKIE + "=" + sessionId + "; Path=/; HttpOnly; SameSite=Lax"
                + (config.secureCookies() ? "; Secure" : "");
    }

    private static Optional<String> sessionIdFromCookie(String header) {
        if (header == null || header.length() > MAX_COOKIE_HEADER_CHARS) {
            return Optional.empty();
        }
        for (String part : header.split(";")) {
            String trimmed = part.trim();
            if (trimmed.startsWith(SESSION_COOKIE + "=")) {
                String value = trimmed.substring(SESSION_COOKIE.length() + 1);
                if (value.length() == 64
                        && value.chars().allMatch(character ->
                                (character >= '0' && character <= '9')
                                        || (character >= 'a' && character <= 'f'))) {
                    return Optional.of(value);
                }
                return Optional.empty();
            }
        }
        return Optional.empty();
    }

    private String exchange(String code, String verifier) throws LoginException {
        StringBuilder form = new StringBuilder()
                .append("grant_type=authorization_code")
                .append("&code=").append(encode(code))
                .append("&redirect_uri=").append(encode(config.redirectUri()))
                .append("&client_id=").append(encode(config.clientId()))
                .append("&code_verifier=").append(encode(verifier));
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(config.tokenUrl()))
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/x-www-form-urlencoded")
                .header("Accept", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(form.toString()));
        if (config.clientSecret() != null) {
            String credential = Base64.getEncoder().encodeToString(
                    (config.clientId() + ":" + config.clientSecret())
                            .getBytes(StandardCharsets.UTF_8));
            builder.header("Authorization", "Basic " + credential);
        }
        HttpResponse<byte[]> response;
        try {
            response = client.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
        } catch (IOException | InterruptedException error) {
            if (error instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new LoginException("login_token_exchange_failed");
        }
        if (response.statusCode() != 200
                || response.body().length > MAX_TOKEN_RESPONSE_BYTES) {
            throw new LoginException("login_token_exchange_failed");
        }
        try {
            JsonNode document = mapper.readTree(response.body());
            String idToken = document.path("id_token").asText("");
            if (idToken.isEmpty() || idToken.length() > OidcAuthenticator.MAX_TOKEN_CHARS) {
                throw new LoginException("login_id_token_missing");
            }
            return idToken;
        } catch (IOException error) {
            throw new LoginException("login_token_exchange_failed");
        }
    }

    /** Read one claim from an already-verified id token. */
    private static String claim(String idToken, String name) throws LoginException {
        String[] parts = idToken.split("\\.");
        if (parts.length != 3) {
            throw new LoginException("login_id_token_missing");
        }
        try {
            JsonNode claims = new com.fasterxml.jackson.databind.ObjectMapper()
                    .readTree(Base64.getUrlDecoder().decode(parts[1]));
            return claims.path(name).asText("");
        } catch (IOException | IllegalArgumentException error) {
            throw new LoginException("login_id_token_missing");
        }
    }

    private static byte[] random(int bytes) {
        byte[] value = new byte[bytes];
        RANDOM.nextBytes(value);
        return value;
    }

    private static String randomHex(int bytes) {
        return HEX.formatHex(random(bytes));
    }

    private static String base64Url(byte[] value) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(value);
    }

    private static byte[] sha256(byte[] value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value);
        } catch (java.security.NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 unavailable", error);
        }
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    private static void requireUrl(String value, String field) {
        requireText(value, field, 512);
        String scheme = URI.create(value).getScheme();
        if (scheme == null || !(scheme.equals("https") || scheme.equals("http"))) {
            throw new IllegalArgumentException("invalid " + field);
        }
    }

    private static void requireText(String value, String field, int max) {
        if (value == null || value.isBlank() || value.length() > max
                || value.chars().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("invalid " + field);
        }
    }

    private static String env(String name) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? null : value.trim();
    }

    private static String envOr(String name, String fallback) {
        String value = env(name);
        return value == null ? fallback : value;
    }
}
