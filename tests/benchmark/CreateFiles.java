import java.util.Arrays;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

// Creates empty files through the HopsFS client, as fast as the given number of threads allows,
// and prints the create rate and per-file create+close latency as one JSON line.
// Usage: java CreateFiles.java <dir> <files> <threads> <name prefix>
public class CreateFiles {
  public static void main(String[] args) throws Exception {
    Path dir = new Path(args[0]);
    int files = Integer.parseInt(args[1]);
    int threads = Integer.parseInt(args[2]);
    String prefix = args[3];
    FileSystem fs = dir.getFileSystem(new Configuration());
    fs.mkdirs(dir);

    long[] micros = new long[files];
    AtomicInteger next = new AtomicInteger();
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    long start = System.nanoTime();
    for (int t = 0; t < threads; t++) {
      pool.submit(() -> {
        int i;
        while ((i = next.getAndIncrement()) < files) {
          long t0 = System.nanoTime();
          try {
            fs.create(new Path(dir, prefix + i), false).close();
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
          micros[i] = (System.nanoTime() - t0) / 1000;
        }
        return null;
      });
    }
    pool.shutdown();
    pool.awaitTermination(1, TimeUnit.DAYS);
    double seconds = (System.nanoTime() - start) / 1e9;
    Arrays.sort(micros);
    System.out.printf("{\"files\":%d,\"threads\":%d,\"seconds\":%.2f,\"files_per_s\":%.1f,"
        + "\"create_ms_p50\":%.1f,\"create_ms_p99\":%.1f,\"end_epoch\":%.3f}%n",
        files, threads, seconds, files / seconds, micros[files / 2] / 1000.0,
        micros[(int) (files * 0.99)] / 1000.0, System.currentTimeMillis() / 1000.0);
  }
}
