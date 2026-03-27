// Producer.java
// Produces items and puts them into the SharedBuffer

public class Producer implements Runnable {

    private SharedBuffer buffer;

    public Producer(SharedBuffer buffer) {
        this.buffer = buffer;
    }

    @Override
    public void run() {
        int item = 1;
        try {
            while (item <= 5) {  // produce 5 items
                buffer.produce(item);
                item++;
                Thread.sleep(500);  // simulate time to produce
            }
        } catch (InterruptedException e) {
            System.out.println("[Producer] Interrupted.");
            Thread.currentThread().interrupt();
        }
    }
}
