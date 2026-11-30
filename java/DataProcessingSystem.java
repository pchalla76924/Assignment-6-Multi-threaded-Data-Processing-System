import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

public class DataProcessingSystem {
    static class Task {
        final int id;
        Task(int id) { this.id = id; }
    }

    static class TaskQueue {
        private final Queue<Task> queue = new LinkedList<>();
        private final ReentrantLock lock = new ReentrantLock();

        void addTask(Task task) {
            lock.lock();
            try { queue.offer(task); }
            finally { lock.unlock(); }
        }

        Task getTask() {
            lock.lock();
            try { return queue.poll(); }
            finally { lock.unlock(); }
        }
    }

    public static void main(String[] args) {
        TaskQueue tasks = new TaskQueue();
        List<String> results = new ArrayList<>();
        ReentrantLock resultLock = new ReentrantLock();
        for (int i = 1; i <= 10; i++) tasks.addTask(new Task(i));

        int workerCount = 3;
        ExecutorService executor = Executors.newFixedThreadPool(workerCount);
        System.out.println("Starting Java Data Processing System...");

        for (int i = 1; i <= workerCount; i++) {
            final int workerId = i;
            executor.submit(() -> {
                System.out.println("Worker-" + workerId + " started.");
                try {
                    while (true) {
                        Task task = tasks.getTask();
                        if (task == null) break;
                        try {
                            System.out.println("Worker-" + workerId + " processing Task " + task.id);
                            Thread.sleep(200);
                            String result = "Worker-" + workerId + " completed Task " + task.id;
                            resultLock.lock();
                            try { results.add(result); }
                            finally { resultLock.unlock(); }
                            System.out.println(result);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            System.err.println("Worker-" + workerId + " interrupted: " + e.getMessage());
                            break;
                        } catch (RuntimeException e) {
                            System.err.println("Worker-" + workerId + " error: " + e.getMessage());
                        }
                    }
                } finally {
                    System.out.println("Worker-" + workerId + " finished.");
                }
            });
        }

        executor.shutdown();
        try {
            if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
                System.err.println("Workers did not finish in time. Forcing shutdown.");
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
            System.err.println("Main thread interrupted while waiting for workers.");
        }

        try (BufferedWriter writer = Files.newBufferedWriter(Path.of("results.txt"))) {
            for (String result : results) {
                writer.write(result);
                writer.newLine();
            }
            System.out.println("All tasks completed successfully.");
            System.out.println("Processed tasks: " + results.size());
            System.out.println("Results saved to results.txt");
        } catch (IOException e) {
            System.err.println("File I/O error: " + e.getMessage());
        }
    }
}
