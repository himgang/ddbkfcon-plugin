/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.himgang.ddbkfcon.coordination;

import org.apache.kafka.connect.errors.ConnectException;
import org.testng.annotations.Test;

import static org.testng.Assert.*;

public class InternalTopicsTest {
    @Test
    public void losingOneTopicIsNotAFirstStart() {
        // Neither was used, or both still exist.
        for (var sizes : new Long[][]{{null, null}, {0L, null}, {null, 0L}, {0L, 0L}, {5L, 7L}, {0L, 7L}}) {
            InternalTopics.requireConsistent("w", "l", sizes[0], sizes[1]);
        }
        assertRejected("topic w is missing", null, 7L);
        assertRejected("topic l is missing", 5L, null);
        assertRejected("topic l is empty", 5L, 0L);
    }

    private static void assertRejected(String reason, Long witness, Long ledger) {
        var failure = expectThrows(ConnectException.class,
                () -> InternalTopics.requireConsistent("w", "l", witness, ledger));
        assertTrue(failure.getMessage().contains(reason), failure.getMessage());
    }
}
