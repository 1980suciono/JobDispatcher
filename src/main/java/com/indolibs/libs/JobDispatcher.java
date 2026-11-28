package com.indolibs.libs;

import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;

public class JobDispatcher {
    private final AtomicInteger counter = new AtomicInteger(1);
    private final AtomicInteger generation = new AtomicInteger(0);
    private final ConcurrentLinkedQueue<QueuedTask> taskQueue = new ConcurrentLinkedQueue<>();
    private final Semaphore jobs;
    private final Object stateLock = new Object();
    private boolean running = false;

    private static final class QueuedTask {
        final int gen;
        final Runnable runnable;

        QueuedTask(int gen, Runnable runnable) {
            this.gen = gen;
            this.runnable = runnable;
        }
    }

    public JobDispatcher(int maxJobs) {
        if (maxJobs <= 0) {
            throw new IllegalArgumentException("maxJobs must be greater than 0");
        }
        this.jobs = new Semaphore(maxJobs);
    }

    public int currentGeneration() {
        return generation.get();
    }

    public void submit(Runnable task) {
        if (task == null) {
            return;
        }
        taskQueue.offer(new QueuedTask(generation.get(), task));
        ensureDispatcherRunning();
    }

    public void submitAll(List<Runnable> tasks) {
        if (tasks == null || tasks.isEmpty()) {
            return;
        }
        int currentGen = generation.get();
        boolean added = false;
        for (Runnable task : tasks) {
            if (currentGen != generation.get()) {
                return;
            }
            if (task != null) {
                taskQueue.offer(new QueuedTask(currentGen, task));
                added = true;
            }
        }
        if (added) {
            ensureDispatcherRunning();
        }
    }

    public void clearTaskQueue() {
        generation.incrementAndGet();
        taskQueue.clear();
    }

    private void ensureDispatcherRunning() {
        boolean shouldStart = false;
        synchronized (stateLock) {
            if (!running) {
                running = true;
                shouldStart = true;
            }
        }
        if (shouldStart) {
            Thread dispatcher = new Thread(this::dispatchLoop, "JobDispatcher-Loop");
            //dispatcher.setDaemon(true);
            dispatcher.start();
        }
    }

    private void dispatchLoop() {
        try {
            while (true) {
                QueuedTask item = taskQueue.poll();
                if (item == null) {
                    synchronized (stateLock) {
                        item = taskQueue.poll();
                        if (item == null) {
                            running = false;
                            return;
                        }
                    }
                }

                if (item.gen != generation.get()) {
                    continue;
                }

                jobs.acquire();
                if (item.gen != generation.get()) {
                    jobs.release();
                    continue;
                }

                final Runnable taskToRun = item.runnable;
                final int workerId = counter.getAndIncrement();
                Thread worker = new Thread(() -> {
                    try {
                        taskToRun.run();
                    } finally {
                        jobs.release();
                    }
                }, "JobDispatcher-Worker-" + workerId);
                worker.start();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            synchronized (stateLock) {
                running = false;
            }
        }
    }
}
