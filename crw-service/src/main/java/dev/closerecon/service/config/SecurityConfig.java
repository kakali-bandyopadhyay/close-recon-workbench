package dev.closerecon.service.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.method.configuration.EnableMethodSecurity;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.provisioning.InMemoryUserDetailsManager;
import org.springframework.security.web.SecurityFilterChain;

@Configuration
@EnableMethodSecurity
public class SecurityConfig {
  @Bean
  SecurityFilterChain filterChain(HttpSecurity http) throws Exception {
    return http.csrf(c -> c.disable())
        .authorizeHttpRequests(
            a ->
                a.requestMatchers(
                        "/actuator/health", "/v3/api-docs/**", "/swagger-ui.html", "/swagger-ui/**")
                    .permitAll()
                    .anyRequest()
                    .authenticated())
        .httpBasic(Customizer.withDefaults())
        .build();
  }

  @Bean
  UserDetailsService users(
      @Value("${CRW_PREPARER_PASSWORD}") String p,
      @Value("${CRW_REVIEWER_PASSWORD}") String r,
      @Value("${CRW_APPROVER_PASSWORD}") String a) {
    return new InMemoryUserDetailsManager(
        User.withUsername("preparer1").password("{noop}" + p).roles("PREPARER").build(),
        User.withUsername("reviewer1").password("{noop}" + r).roles("REVIEWER").build(),
        User.withUsername("approver1").password("{noop}" + a).roles("APPROVER").build());
  }
}
