// Consumer.java
// Consumes items from the SharedBuffer

public class Consumer implements Runnable {

    private SharedBuffer buffer;

    public Consumer(SharedBuffer buffer) {
        this.buffer = buffer;
    }

    @Override
    public void run() {
        try {
            for (int i = 0; i < 5; i++) {  // consume 5 items
                int item = buffer.consume();
                Thread.sleep(800);  // simulate time to process
            }
        } catch (InterruptedException e) {
            System.out.println("[Consumer] Interrupted.");
            Thread.currentThread().interrupt();
        }
    }
}
