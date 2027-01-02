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

import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.IntSupplier;

/**
 * The object-key allocation state shared by all streaming upload producers of one endpoint.
 *
 * <p>
 * Only naming state is shared. Multipart upload buffers, upload IDs, locks and timeout tasks remain owned by each
 * producer.
 * </p>
 */
public final class AWS2S3StreamUploadNamingState {

    private static final int MAX_COUNTED_WINDOWS = 10000;

    private int nextProgressivePart;
    private boolean progressivePartInitialized;
    private int activeProducers;

    // The next suffix to reserve for each timestamp window. A value is advanced when the key is
    // reserved, not when the upload completes: another producer must not reserve the same key
    // while the first producer still has an open multipart upload.
    private final Map<Long, Integer> nextTimestampUploadByWindow = new LinkedHashMap<>();
    private final Map<Long, Integer> activeTimestampUploadsByWindow = new HashMap<>();

    /**
     * Registers a started producer. Producers of the same endpoint share one naming session. When the last producer has
     * stopped, the next session starts afresh: {@code override} starts at zero, while {@code lastPart} initializes from
     * the bucket exactly once for all producers.
     */
    public synchronized void producerStarted(boolean useLastPart, IntSupplier initialPart) {
        // The allocator belongs to the endpoint, not to a producer start/stop session. Keep its
        // counters when all producers stop: a stopped route can be started again with the same
        // endpoint, and its next upload must not replace an object completed by the earlier run.
        if (!progressivePartInitialized) {
            nextProgressivePart = useLastPart ? initialPart.getAsInt() : 0;
            progressivePartInitialized = true;
        }
        activeProducers++;
    }

    /** Unregisters a stopped producer. State is reset when the next producer session starts. */
    public synchronized void producerStopped() {
        if (activeProducers > 0) {
            activeProducers--;
        }
    }

    /** Reserves and returns a unique progressive part number for this endpoint. */
    public synchronized int nextProgressivePart() {
        progressivePartInitialized = true;
        return nextProgressivePart++;
    }

    /**
     * Releases a progressive number when the multipart upload using it was aborted before it became an S3 object. Only
     * the most recently reserved number can be returned: if a later producer has already reserved another number, leave
     * a gap rather than risk reusing a key.
     */
    public synchronized void releaseProgressivePart(int part) {
        if (part == nextProgressivePart - 1) {
            nextProgressivePart = part;
        }
    }

    /**
     * Reserves the next object number for a timestamp window. The initial count is obtained from the bucket only the
     * first time this endpoint sees the window. Failed uploads may leave a gap, but a key is never reused by another
     * producer of this endpoint.
     */
    public synchronized int reserveTimestampUpload(long timestampWindow, IntSupplier initialCount) {
        Integer next = nextTimestampUploadByWindow.get(timestampWindow);
        if (next == null) {
            next = initialCount.getAsInt();
        }
        nextTimestampUploadByWindow.put(timestampWindow, next + 1);
        activeTimestampUploadsByWindow.merge(timestampWindow, 1, Integer::sum);
        trimTimestampWindows();
        return next;
    }

    /** Releases an open upload reservation after it completed or was aborted. */
    public synchronized void releaseTimestampUpload(long timestampWindow) {
        Integer active = activeTimestampUploadsByWindow.get(timestampWindow);
        if (active != null) {
            if (active == 1) {
                activeTimestampUploadsByWindow.remove(timestampWindow);
            } else {
                activeTimestampUploadsByWindow.put(timestampWindow, active - 1);
            }
        }
        trimTimestampWindows();
    }

    // Preserve the memory bound without evicting a window that still has an open multipart upload.
    private void trimTimestampWindows() {
        while (nextTimestampUploadByWindow.size() > MAX_COUNTED_WINDOWS) {
            boolean removed = false;
            Iterator<Long> windows = nextTimestampUploadByWindow.keySet().iterator();
            while (windows.hasNext()) {
                Long window = windows.next();
                if (!activeTimestampUploadsByWindow.containsKey(window)) {
                    windows.remove();
                    removed = true;
                    break;
                }
            }
            if (!removed) {
                // More than MAX_COUNTED_WINDOWS uploads are open at once. Keep their reservations
                // until they close; the map is trimmed as soon as one of them is released.
                return;
            }
        }
    }
}
