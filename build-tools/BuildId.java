import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.stream.Stream;

/** Computes the content id for crw-core without hashing this script. */
public final class BuildId {
    private BuildId() { }

    public static void main(String[] args) throws Exception {
        Path root = Path.of(".").toAbsolutePath().normalize();
        Path output = root.resolve("crw-core/target/classes/build-id.properties");
        for (int i = 0; i < args.length; i++) {
            if ("--root".equals(args[i])) root = Path.of(args[++i]).toAbsolutePath().normalize();
            else if ("--output".equals(args[i])) output = Path.of(args[++i]).toAbsolutePath().normalize();
            else throw new IllegalArgumentException("Unknown argument: " + args[i]);
        }
        String id = compute(root);
        String git = gitMetadata(root);
        Files.createDirectories(output.getParent());
        Files.writeString(output, "matcher.build.id=" + id + "\ngit.commit=" + git + "\n", StandardCharsets.UTF_8);
        System.out.println(id);
    }

    public static String compute(Path root) throws IOException {
        Path core = root.resolve("crw-core");
        List<Path> files;
        try (Stream<Path> walk = Files.walk(core.resolve("src/main"))) {
            files = walk.filter(Files::isRegularFile).sorted().toList();
        }
        files = new java.util.ArrayList<>(files);
        files.add(core.resolve("pom.xml"));
        files.sort((a, b) -> relative(root, a).compareTo(relative(root, b)));
        StringBuilder lines = new StringBuilder();
        for (Path file : files) lines.append(relative(root, file)).append(':').append(sha256(Files.readAllBytes(file))).append('\n');
        return sha256(lines.toString().getBytes(StandardCharsets.UTF_8));
    }

    private static String relative(Path root, Path file) {
        return root.relativize(file).toString().replace('\\', '/');
    }

    private static String gitMetadata(Path root) {
        try {
            Process commit = new ProcessBuilder("git", "rev-parse", "--short", "HEAD").directory(root.toFile()).redirectErrorStream(true).start();
            String hash = new String(commit.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
            if (commit.waitFor() != 0 || hash.isEmpty()) return "none";
            Process status = new ProcessBuilder("git", "status", "--porcelain").directory(root.toFile()).redirectErrorStream(true).start();
            String dirty = new String(status.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            if (status.waitFor() != 0) return "none";
            return hash + (dirty.isBlank() ? "" : "-dirty");
        } catch (Exception e) {
            return "none";
        }
    }

    private static String sha256(byte[] bytes) {
        try { return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)); }
        catch (NoSuchAlgorithmException e) { throw new IllegalStateException("SHA-256 unavailable", e); }
    }
}
