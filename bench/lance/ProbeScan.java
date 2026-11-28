import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.*; import org.apache.arrow.vector.ipc.*;
import java.nio.file.*;
public final class ProbeScan {
  public static void main(String[] a) throws Exception {
    try (var alloc = new RootAllocator(Long.MAX_VALUE);
         var d = org.lance.Dataset.open(a[0], alloc);
         var s = d.newScan();
         var it = s.scanBatches()) {
      long n = 0; double sum = 0;
      while (it.loadNextBatch()) {
        var root = it.getVectorSchemaRoot();
        n += root.getRowCount();
        var v = (Float8Vector) root.getVector("value");
        for (int i = 0; i < root.getRowCount(); i++) if (!v.isNull(i)) sum += v.get(i);
      }
      System.out.println("rows=" + n + " sum=" + String.format("%.2f", sum));
    }
  }
}
