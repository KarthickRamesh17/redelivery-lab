import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.spi.ToolProvider;

/** Offline build for contributors with a JDK. Run from the root with java Build.java. */
public final class Build {
    private static final String PACKAGE = "io.github.karthickramesh17.redelivery.";
    private static final Path BUILD = Path.of("build");
    private static final Path JAR = BUILD.resolve("redelivery-lab.jar");

    public static void main(String[] args) throws Exception {
        if (Runtime.version().feature() < 21) throw new IllegalStateException("Use JDK 21 or newer");
        Files.createDirectories(BUILD);
        Path scratch = Files.createTempDirectory(BUILD, "compile-");
        try {
            Path main = Files.createDirectory(scratch.resolve("main"));
            Path tests = Files.createDirectory(scratch.resolve("tests"));
            compile("src/main/java", main, main);
            compile("src/test/java", tests, main);
            var java = Path.of(System.getProperty("java.home"), "bin", "java");
            String classpath = main + System.getProperty("path.separator") + tests;
            int result = new ProcessBuilder(java.toString(), "-cp", classpath, PACKAGE + "Checks")
                    .inheritIO().start().waitFor();
            if (result != 0) throw new IllegalStateException("Tests failed");
            Files.copy(Path.of("LICENSE"), Files.createDirectories(main.resolve("META-INF")).resolve("LICENSE"));
            Path output = scratch.resolve("redelivery-lab.jar");
            runTool("jar", List.of("--create", "--file", output.toString(), "--main-class",
                    PACKAGE + "OrderDemo", "-C", main.toString(), "."));
            Files.move(output, JAR, StandardCopyOption.REPLACE_EXISTING);
            System.out.println("Built " + JAR);
        } finally {
            try (var paths = Files.walk(scratch)) {
                for (var file : paths.sorted(Comparator.reverseOrder()).toList()) Files.delete(file);
            }
        }
    }

    private static void compile(String directory, Path destination, Path classpath) throws IOException {
        var options = new ArrayList<>(List.of("-encoding", "UTF-8", "-Xlint:all", "-Werror",
                "-proc:none", "-d", destination.toString(), "-classpath", classpath.toString()));
        if (Runtime.version().feature() > 21) options.addAll(List.of("--release", "21"));
        try (var sources = Files.walk(Path.of(directory))) {
            sources.map(Path::toString).filter(name -> name.endsWith(".java")).sorted().forEach(options::add);
        }
        runTool("javac", options);
    }

    private static void runTool(String tool, List<String> options) {
        var provider = ToolProvider.findFirst(tool).orElseThrow(() ->
                new IllegalStateException("Missing " + tool + ". Install a full JDK."));
        if (provider.run(System.out, System.err, options.toArray(String[]::new)) != 0) {
            throw new IllegalStateException(tool + " failed");
        }
    }
}
