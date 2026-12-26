/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.nifi.util;

import org.apache.nifi.controller.queue.QueueSize;
import org.apache.nifi.processor.FlowFileFilter;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class MockFlowFileQueue {

    private final BlockingQueue<MockFlowFile> queue;

    private final ReadWriteLock rwLock = new ReentrantReadWriteLock();
    private final Lock readLock = rwLock.readLock();
    private final Lock writeLock = rwLock.writeLock();

    public MockFlowFileQueue() {
        queue = new LinkedBlockingQueue<>();
    }

    public void offer(final MockFlowFile flowFile) {
        writeLock.lock();
        try {
            queue.offer(flowFile);
        } finally {
            writeLock.unlock();
        }
    }

    public MockFlowFile poll() {
        writeLock.lock();
        try {
            return queue.poll();
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * Removes and returns the FlowFiles accepted by the filter, holding exclusive access to the queue until filtering is complete
     *
     * @param filter the filter to apply to queued FlowFiles
     * @return the FlowFiles accepted by the filter
     */
    public List<MockFlowFile> poll(final FlowFileFilter filter) {
        writeLock.lock();
        try {
            final List<MockFlowFile> selected = new ArrayList<>();
            final List<MockFlowFile> unselected = new ArrayList<>();

            while (true) {
                final MockFlowFile flowFile = queue.poll();
                if (flowFile == null) {
                    break;
                }

                final FlowFileFilter.FlowFileFilterResult filterResult = filter.filter(flowFile);
                if (filterResult.isAccept()) {
                    selected.add(flowFile);
                } else {
                    unselected.add(flowFile);
                }

                if (!filterResult.isContinue()) {
                    break;
                }
            }

            queue.addAll(unselected);
            return selected;
        } finally {
            writeLock.unlock();
        }
    }

    public void addAll(final Collection<MockFlowFile> flowFiles) {
        writeLock.lock();
        try {
            queue.addAll(flowFiles);
        } finally {
            writeLock.unlock();
        }
    }

    public QueueSize size() {
        readLock.lock();
        try {
            final int count = queue.size();

            long contentSize = 0L;
            for (final MockFlowFile flowFile : queue) {
                contentSize += flowFile.getSize();
            }
            return new QueueSize(count, contentSize);
        } finally {
            readLock.unlock();
        }
    }

    public boolean isEmpty() {
        return size().getObjectCount() == 0;
    }
}
