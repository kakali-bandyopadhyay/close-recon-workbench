package dev.closerecon.service.api;
import org.junit.jupiter.api.Test;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.web.servlet.resource.NoResourceFoundException;
import static org.assertj.core.api.Assertions.assertThat;
class ProblemHandlerTest {
 private final ProblemHandler handler=new ProblemHandler();
 @Test void unknownResourceProducesRfc9457NotFound() throws Exception {
  var request=new MockHttpServletRequest("GET","/missing");
  var problem=handler.notFound(new NoResourceFoundException(HttpMethod.GET,"/missing","not found"),request);
  assertThat(problem.getStatus()).isEqualTo(HttpStatus.NOT_FOUND.value());
  assertThat(problem.getTitle()).isEqualTo("Not Found");
  assertThat(problem.getInstance().toString()).isEqualTo("/missing");
 }
 @Test void invalidRequestProducesRfc9457BadRequest() {
  HttpServletRequest request=new MockHttpServletRequest("POST","/api/v1/request");
  var problem=handler.badRequest(new IllegalArgumentException("invalid"),request);
  assertThat(problem.getStatus()).isEqualTo(HttpStatus.BAD_REQUEST.value());
  assertThat(problem.getTitle()).isEqualTo("Bad Request");
 }
}
