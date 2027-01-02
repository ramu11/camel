/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.camel.component.aws2.s3.stream;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntSupplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class AWS2S3StreamUploadNamingStateTest {

    @Test
    public void progressivePartReservationsAreUniqueAcrossThreads() throws Exception {
        AWS2S3StreamUploadNamingState state = new AWS2S3StreamUploadNamingState();
        int count = 64;
        CountDownLatch ready = new CountDownLatch(count);
        CountDownLatch start = new CountDownLatch(1);
        Set<Integer> parts = ConcurrentHashMap.newKeySet();
        Thread[] threads = new Thread[count];

        IntStream.range(0, count).forEach(i -> threads[i] = new Thread(() -> {
            ready.countDown();
            try {
                assertTrue(start.await(10, TimeUnit.SECONDS));
                parts.add(state.nextProgressivePart());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }, "progressive-part-" + i));

        for (Thread thread : threads) {
            thread.start();
        }
        assertTrue(ready.await(10, TimeUnit.SECONDS));
        start.countDown();
        for (Thread thread : threads) {
            thread.join(10000);
            assertFalse(thread.isAlive(), "part reservation thread did not finish");
        }

        assertEquals(count, parts.size());
        assertEquals(IntStream.range(0, count).boxed().collect(Collectors.toSet()), parts);
    }

    @Test
    public void lastPartInitializationIsSharedAndProgressContinuesAfterAllProducersStop() {
        AWS2S3StreamUploadNamingState state = new AWS2S3StreamUploadNamingState();
        AtomicInteger initializations = new AtomicInteger();

        state.producerStarted(true, () -> {
            initializations.incrementAndGet();
            return 7;
        });
        state.producerStarted(true, () -> {
            initializations.incrementAndGet();
            return 100;
        });

        assertEquals(1, initializations.get());
        assertEquals(7, state.nextProgressivePart());
        assertEquals(8, state.nextProgressivePart());
        state.producerStopped();
        state.producerStopped();

        // Stopping every producer does not reset state owned by the still-cached endpoint.
        // A later producer of this endpoint continues after the last reserved key.
        state.producerStarted(false, null);
        assertEquals(9, state.nextProgressivePart());
        assertEquals(1, initializations.get(), "lastPart is initialized once for the endpoint lifetime");
        state.producerStopped();
    }

    @Test
    public void failedProgressiveReservationIsReturnedOnlyWhenItIsTheLatestNumber() {
        AWS2S3StreamUploadNamingState state = new AWS2S3StreamUploadNamingState();
        state.producerStarted(false, null);

        int first = state.nextProgressivePart();
        int second = state.nextProgressivePart();
        assertEquals(0, first);
        assertEquals(1, second);

        // An older failed reservation cannot move the counter back over a newer reservation.
        state.releaseProgressivePart(first);
        assertEquals(2, state.nextProgressivePart());

        // The latest failed reservation can be reused because no other producer has reserved it.
        state.releaseProgressivePart(2);
        assertEquals(2, state.nextProgressivePart());
        state.producerStopped();
    }

    @Test
    public void timestampReservationsAreAtomicAndScopedToTheirWindow() throws Exception {
        AWS2S3StreamUploadNamingState state = new AWS2S3StreamUploadNamingState();
        AtomicInteger bucketLookups = new AtomicInteger();
        IntSupplier initialCount = () -> {
            bucketLookups.incrementAndGet();
            return 3;
        };
        state.producerStarted(false, null);
        int count = 64;
        CountDownLatch ready = new CountDownLatch(count);
        CountDownLatch start = new CountDownLatch(1);
        Set<Integer> reservations = ConcurrentHashMap.newKeySet();
        Thread[] threads = new Thread[count];

        IntStream.range(0, count).forEach(i -> threads[i] = new Thread(() -> {
            ready.countDown();
            try {
                assertTrue(start.await(10, TimeUnit.SECONDS));
                reservations.add(state.reserveTimestampUpload(1000L, initialCount));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }, "timestamp-window-reservation-" + i));

        for (Thread thread : threads) {
            thread.start();
        }
        assertTrue(ready.await(10, TimeUnit.SECONDS));
        start.countDown();
        for (Thread thread : threads) {
            thread.join(10000);
            assertFalse(thread.isAlive(), "timestamp reservation thread did not finish");
        }

        assertEquals(count, reservations.size());
        assertEquals(IntStream.range(3, 3 + count).boxed().collect(Collectors.toSet()), reservations);
        assertEquals(1, bucketLookups.get(), "the initial bucket count is read once for a window");
        assertEquals(3, state.reserveTimestampUpload(2000L, initialCount));
        assertEquals(2, bucketLookups.get(), "a different window has its own initial bucket count");
        for (int i = 0; i < count; i++) {
            state.releaseTimestampUpload(1000L);
        }
        state.releaseTimestampUpload(2000L);
        state.producerStopped();

        state.producerStarted(false, null);
        assertEquals(3 + count, state.reserveTimestampUpload(1000L, initialCount),
                "the same endpoint keeps its timestamp-window reservations across producer restarts");
        assertEquals(2, bucketLookups.get(), "the bucket is scanned once per window for this endpoint");
        state.producerStopped();
    }

    @Test
    public void activeTimestampWindowIsNotEvictedWhenTheWindowCacheReachesItsLimit() {
        AWS2S3StreamUploadNamingState state = new AWS2S3StreamUploadNamingState();
        AtomicInteger bucketLookups = new AtomicInteger();
        IntSupplier initialCount = () -> {
            bucketLookups.incrementAndGet();
            return 0;
        };
        state.producerStarted(false, null);

        assertEquals(0, state.reserveTimestampUpload(0L, initialCount));
        for (long window = 1; window <= 10000; window++) {
            assertEquals(0, state.reserveTimestampUpload(window, initialCount));
            state.releaseTimestampUpload(window);
        }

        // Window 0 is still open even though more than 10,000 newer windows were seen.
        assertEquals(1, state.reserveTimestampUpload(0L, initialCount));
        assertEquals(10001, bucketLookups.get(), "an open window must not be evicted and listed again");
        state.releaseTimestampUpload(0L);
        state.releaseTimestampUpload(0L);
        state.producerStopped();
    }
}
