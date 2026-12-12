package dev.closerecon.service.api;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.servlet.resource.NoResourceFoundException;
import dev.closerecon.service.runs.PendingInputException;
import java.net.URI;
@RestControllerAdvice
public class ProblemHandler {
 @ExceptionHandler(NoResourceFoundException.class) ProblemDetail notFound(NoResourceFoundException e,HttpServletRequest request) { return problem(HttpStatus.NOT_FOUND,"Resource not found",request); }
 @ExceptionHandler(PendingInputException.class) ProblemDetail pending(PendingInputException e,HttpServletRequest request) { var p=problem(HttpStatus.UNPROCESSABLE_ENTITY,e.getMessage(),request); p.setProperty("code","PENDING_INPUT"); p.setProperty("pendingInputReasons",e.pendingInputReasons()); return p; }
 @ExceptionHandler({MethodArgumentNotValidException.class,org.springframework.http.converter.HttpMessageNotReadableException.class,IllegalArgumentException.class}) ProblemDetail badRequest(Exception e,HttpServletRequest request) { return problem(HttpStatus.BAD_REQUEST,"Invalid request",request); }
 private ProblemDetail problem(HttpStatus status,String detail,HttpServletRequest request) { var p=ProblemDetail.forStatusAndDetail(status,detail); p.setTitle(status.getReasonPhrase()); p.setType(URI.create("about:blank")); p.setInstance(URI.create(request.getRequestURI())); return p; }
}
