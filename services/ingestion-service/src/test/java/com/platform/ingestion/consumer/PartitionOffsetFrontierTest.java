package com.platform.ingestion.consumer;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class PartitionOffsetFrontierTest {

    @Test
    void higherCompletionCannotMoveFrontierPastUnfinishedLowerOffset() {
        PartitionOffsetFrontier frontier = new PartitionOffsetFrontier();
        frontier.initialize(4);

        frontier.complete(5);

        assertThat(frontier.nextOffset()).isEqualTo(4);

        frontier.complete(4);

        assertThat(frontier.nextOffset()).isEqualTo(6);
    }

    @Test
    void inOrderCompletionAdvancesOneOffsetAtATime() {
        PartitionOffsetFrontier frontier = new PartitionOffsetFrontier();
        frontier.initialize(0);

        frontier.complete(0);
        frontier.complete(1);
        frontier.complete(2);

        assertThat(frontier.nextOffset()).isEqualTo(3);
    }

    @Test
    void advanceToSkipsCompactedGapOnlyWhenSafe() {
        PartitionOffsetFrontier frontier = new PartitionOffsetFrontier();
        frontier.initialize(4);
        frontier.complete(5);

        frontier.advanceTo(10);

        assertThat(frontier.nextOffset()).isEqualTo(10);
        frontier.complete(10);
        assertThat(frontier.nextOffset()).isEqualTo(11);
    }

    @Test
    void duplicateCompletionIsIgnored() {
        PartitionOffsetFrontier frontier = new PartitionOffsetFrontier();
        frontier.initialize(0);
        frontier.complete(0);

        frontier.complete(0);

        assertThat(frontier.nextOffset()).isEqualTo(1);
    }
}
