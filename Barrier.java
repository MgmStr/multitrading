public class Barrier {
    private final int threads;
    private int count =0 ;
    private int generation = 0;

    public Barrier(int threads){
        this.threads = threads;
    }
    public synchronized void await() throws InterruptedException {
        int current = generation;
        count++;
        if(count<threads)
            while(generation == current)
                wait();
        else{
            count =0;
            generation++;
            notifyAll();
        }
    }
}
