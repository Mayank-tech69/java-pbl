// SharedBuffer.java
// Shared resource between Producer and Consumer threads
// Uses wait(), notify() for thread communication

public class SharedBuffer {

    private int data;
    private boolean hasData = false;  // buffer state flag

    // Called by Producer thread
    public synchronized void produce(int value) throws InterruptedException {

        // Wait while buffer is FULL (hasData = true)
        while (hasData) {
            System.out.println("[Producer] Buffer full. Waiting...");
            wait();  // releases lock and suspends Producer thread
        }

        // Buffer is empty — safe to produce
        this.data = value;
        this.hasData = true;
        System.out.println("[Producer] Produced: " + value);

        notify();  // wake up the waiting Consumer thread
    }

    // Called by Consumer thread
    public synchronized int consume() throws InterruptedException {

        // Wait while buffer is EMPTY (hasData = false)
        while (!hasData) {
            System.out.println("[Consumer] Buffer empty. Waiting...");
            wait();  // releases lock and suspends Consumer thread
        }

        // Buffer has data — safe to consume
        int value = this.data;
        this.hasData = false;
        System.out.println("[Consumer] Consumed: " + value);

        notify();  // wake up the waiting Producer thread
        return value;
    }
}
