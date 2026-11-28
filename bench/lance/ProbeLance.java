import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.ipc.ArrowFileReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

public class ProbeLance {
    public static void main(String[] args) throws Exception {
        // list staged files left behind, and try opening with the java API
        Files.find(Path.of("."), Integer.MAX_VALUE, (p, a) -> p.toString().endsWith(".arrow")).forEach(p -> System.out.println("staged: " + p));
        try (BufferAllocator a = new RootAllocator(Long.MAX_VALUE)) {
            Path lance = Path.of(args[0]);
            try (var d = org.lance.Dataset.open(lance.toString(), a)) {
                System.out.println("open OK, countRows=" + d.countRows());
                System.out.println("schema=" + d.getSchema());
            } catch (Exception e) {
                System.out.println("open FAILED: " + e);
            }
        }
    }
}
