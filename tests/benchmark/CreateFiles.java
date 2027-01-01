import java.util.Arrays;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

// Creates empty files through the HopsFS client, as fast as the given number of threads allows,
// and prints the create rate and per-file create+close latency as one JSON line for each run.
// With several directories, each round runs once in each of them, so that they can be compared.
// Usage: java CreateFiles.java <dir>[,<dir>...] <files> <threads> <name prefix> [<rounds>]
public class CreateFiles {
  public static void main(String[] args) throws Exception {
    String[] dirs = args[0].split(",");
    int rounds = args.length > 4 ? Integer.parseInt(args[4]) : 1;
    for (int round = 0; round < rounds; round++) {
      for (String dir : dirs) {
        String prefix = rounds == 1 ? args[3] : args[3] + round + "-";
        run(new Path(dir), Integer.parseInt(args[1]), Integer.parseInt(args[2]), prefix, round);
      }
    }
  }

  private static void run(Path dir, int files, int threads, String prefix, int round) throws Exception {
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
    System.out.printf("{\"dir\":\"%s\",\"round\":%d,\"files\":%d,\"threads\":%d,\"seconds\":%.2f,\"files_per_s\":%.1f,"
        + "\"create_ms_p50\":%.1f,\"create_ms_p99\":%.1f,\"end_epoch\":%.3f}%n",
        dir.getName(), round, files, threads, seconds, files / seconds, micros[files / 2] / 1000.0,
        micros[(int) (files * 0.99)] / 1000.0, System.currentTimeMillis() / 1000.0);
  }
}
