package io.github.himgang.ddbkfcon;

import org.apache.kafka.connect.runtime.Worker;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotEquals;

/** Tests Kafka Connect's identity helper, not a running EOS worker or its fencing protocol. */
public class ConnectTaskTransactionalIdTest {
    @Test
    public void identityDependsOnGroupConnectorAndTask() {
        String original = Worker.taskTransactionalId("group", "connector", 0);
        assertEquals(original, "group-connector-0");
        assertEquals(Worker.taskTransactionalId("group", "connector", 0), original);
        assertNotEquals(Worker.taskTransactionalId("other-group", "connector", 0), original);
        assertNotEquals(Worker.taskTransactionalId("group", "other-connector", 0), original);
        assertNotEquals(Worker.taskTransactionalId("group", "connector", 1), original);
    }

    @Test
    public void hyphenDelimitedGroupAndConnectorAreNotGloballyUnambiguous() {
        assertEquals(Worker.taskTransactionalId("a-b", "c", 0),
                Worker.taskTransactionalId("a", "b-c", 0));
    }
}
