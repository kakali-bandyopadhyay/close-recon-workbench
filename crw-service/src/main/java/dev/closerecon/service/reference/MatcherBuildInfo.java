package dev.closerecon.service.reference;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;
import org.springframework.stereotype.Component;

@Component
public class MatcherBuildInfo {
    private final String matcherBuildId;
    private final String gitCommit;

    public MatcherBuildInfo() {
        Properties properties = new Properties();
        try (InputStream input = MatcherBuildInfo.class.getResourceAsStream("/build-id.properties")) {
            if (input == null) throw new IllegalStateException("build-id.properties is missing from crw-core");
            properties.load(input);
        } catch (IOException e) {
            throw new IllegalStateException("Could not read matcher build metadata", e);
        }
        matcherBuildId = properties.getProperty("matcher.build.id");
        gitCommit = properties.getProperty("git.commit", "none");
    }

    public String matcherBuildId() { return matcherBuildId; }
    public String gitCommit() { return gitCommit; }
}
