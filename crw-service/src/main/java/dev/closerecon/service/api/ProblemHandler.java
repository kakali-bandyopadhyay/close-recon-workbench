package dev.closerecon.service.api;

import dev.closerecon.core.signoff.SignOffRefused;
import dev.closerecon.service.runs.PendingInputException;
import dev.closerecon.service.signoff.CloseTransitionService;
import jakarta.servlet.http.HttpServletRequest;
import java.net.URI;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.resource.NoResourceFoundException;

@RestControllerAdvice
public class ProblemHandler {
  @ExceptionHandler(NoResourceFoundException.class)
  ProblemDetail notFound(NoResourceFoundException e, HttpServletRequest request) {
    return problem(HttpStatus.NOT_FOUND, "Resource not found", request);
  }

  @ExceptionHandler(PendingInputException.class)
  ProblemDetail pending(PendingInputException e, HttpServletRequest request) {
    var p = problem(HttpStatus.UNPROCESSABLE_ENTITY, e.getMessage(), request);
    p.setProperty("code", "PENDING_INPUT");
    p.setProperty("pendingInputReasons", e.pendingInputReasons());
    return p;
  }

  @ExceptionHandler(SignOffRefused.class)
  ResponseEntity<ProblemDetail> refused(SignOffRefused e, HttpServletRequest request) {
    HttpStatus status = HttpStatus.valueOf(e.refusal().httpStatus());
    var p = problem(status, e.getMessage(), request);
    p.setProperty("refusal", e.refusal().name());
    p.setProperty("details", e.details());
    return ResponseEntity.status(status).body(p);
  }

  @ExceptionHandler(CloseTransitionService.MissingIfMatchException.class)
  ProblemDetail missingIfMatch(HttpServletRequest request) {
    return problem(HttpStatus.BAD_REQUEST, "If-Match required", request);
  }

  @ExceptionHandler(CloseTransitionService.EtagMismatchException.class)
  ProblemDetail etagMismatch(HttpServletRequest request) {
    return problem(
        HttpStatus.PRECONDITION_FAILED, "ETag does not match the current version", request);
  }

  @ExceptionHandler(IllegalStateException.class)
  ProblemDetail illegalState(IllegalStateException e, HttpServletRequest request) {
    return problem(HttpStatus.CONFLICT, e.getMessage(), request);
  }

  @ExceptionHandler(java.util.NoSuchElementException.class)
  ProblemDetail notFoundElement(HttpServletRequest request) {
    return problem(HttpStatus.NOT_FOUND, "Resource not found", request);
  }

  @ExceptionHandler({
    MethodArgumentNotValidException.class,
    org.springframework.http.converter.HttpMessageNotReadableException.class,
    IllegalArgumentException.class
  })
  ProblemDetail badRequest(Exception e, HttpServletRequest request) {
    return problem(HttpStatus.BAD_REQUEST, "Invalid request", request);
  }

  private ProblemDetail problem(HttpStatus status, String detail, HttpServletRequest request) {
    var p = ProblemDetail.forStatusAndDetail(status, detail);
    p.setTitle(status.getReasonPhrase());
    p.setType(URI.create("about:blank"));
    p.setInstance(URI.create(request.getRequestURI()));
    return p;
  }
}
