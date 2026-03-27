// Main.java
// Entry point — creates SharedBuffer, Producer, Consumer threads and starts them

public class Main {

    public static void main(String[] args) throws InterruptedException {

        SharedBuffer buffer = new SharedBuffer();

        // Create threads
        Thread producerThread = new Thread(new Producer(buffer), "ProducerThread");
        Thread consumerThread = new Thread(new Consumer(buffer), "ConsumerThread");

        System.out.println("=== Producer-Consumer Problem ===");
        System.out.println("Using wait(), notify() for thread communication\n");

        // Start both threads
        producerThread.start();
        consumerThread.start();

        // Wait for both to finish
        producerThread.join();
        consumerThread.join();

        System.out.println("\n=== Done. All items produced and consumed. ===");
    }
}
