package com.platform.operations;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CanonicalParametersTest {
    private static final String EMPTY_HASH =
            "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a";
    private static final String RESTART_HASH =
            "5c92edd0a948498c3297e16c3ac07080cacd99a84d8ac8cad52612d2ddb630b5";

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void hashesMatchTheCanonicalAgentContract() {
        assertThat(CanonicalParameters.hash(Map.of())).isEqualTo(EMPTY_HASH);
        assertThat(CanonicalParameters.hash(Map.of("unit", "capstone-demo.service")))
                .isEqualTo(RESTART_HASH);
    }

    @Test
    void objectKeysAreSortedRecursively() throws Exception {
        String left = CanonicalParameters.canonicalize(mapper.readTree(
                "{\"z\":1,\"a\":{\"y\":true,\"b\":null}}")).hash();
        String right = CanonicalParameters.canonicalize(mapper.readTree(
                "{\"a\":{\"b\":null,\"y\":true},\"z\":1}")).hash();
        assertThat(left).isEqualTo(right);
    }

    @Test
    void rejectsAmbiguousOrUnboundedArguments() throws Exception {
        assertThatThrownBy(() -> CanonicalParameters.canonicalize(mapper.readTree("{\"x\":1.5}")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("argument_type_invalid");
        assertThatThrownBy(() -> CanonicalParameters.canonicalize(mapper.readTree("[1]")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("arguments_must_be_object");
        assertThatThrownBy(() -> CanonicalParameters.canonicalize(mapper.readTree("{\"é\":1}")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("argument_key_invalid");
        assertThatThrownBy(() -> CanonicalParameters.validateForOperation(
                "service.restart", Map.of("unit", "bad unit")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("unit_invalid");
        assertThatThrownBy(() -> CanonicalParameters.validateForOperation(
                "host.cpu.inspect", Map.of("unit", "x")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("operation_accepts_no_arguments");
    }

    @Test
    void topLevelMapCopyKeepsNullValues() {
        Map<String, Object> source = new LinkedHashMap<>();
        source.put("nullable", null);
        assertThat(CanonicalParameters.immutable(source)).containsEntry("nullable", null);
    }
}
