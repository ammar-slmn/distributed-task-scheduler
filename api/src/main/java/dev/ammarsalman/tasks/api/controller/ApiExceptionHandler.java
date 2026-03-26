package dev.ammarsalman.tasks.api.controller;

import dev.ammarsalman.tasks.api.dto.ApiErrorResponse;
import dev.ammarsalman.tasks.api.service.TaskConflictException;
import dev.ammarsalman.tasks.api.service.TaskIdempotencyConflictException;
import dev.ammarsalman.tasks.api.service.TaskNotFoundException;
import jakarta.servlet.http.HttpServletRequest;
import java.time.Instant;
import java.util.stream.Collectors;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.FieldError;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.HandlerMethodValidationException;

@RestControllerAdvice
public class ApiExceptionHandler {

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ApiErrorResponse> handleMethodArgumentNotValid( MethodArgumentNotValidException exception, HttpServletRequest request) {
        String message = exception
                .getBindingResult()
                .getFieldErrors()
                .stream()
                .map(this::fieldValidationMessage)
                .collect(Collectors.joining("; "));

        return errorResponse(HttpStatus.BAD_REQUEST, "VALIDATION_ERROR", message, request.getRequestURI());
    }

    @ExceptionHandler(HandlerMethodValidationException.class)
    public ResponseEntity<ApiErrorResponse> handleHandlerMethodValidation( HandlerMethodValidationException exception, HttpServletRequest request) {
        return errorResponse(HttpStatus.BAD_REQUEST, "VALIDATION_ERROR", exception.getMessage(), request.getRequestURI());
    }

    @ExceptionHandler(TaskNotFoundException.class)
    public ResponseEntity<ApiErrorResponse> handleTaskNotFound(TaskNotFoundException exception, HttpServletRequest request) {
        return errorResponse(HttpStatus.NOT_FOUND, "TASK_NOT_FOUND", exception.getMessage(), request.getRequestURI());
    }

    @ExceptionHandler(TaskIdempotencyConflictException.class)
    public ResponseEntity<ApiErrorResponse> handleTaskIdempotencyConflict( TaskIdempotencyConflictException exception, HttpServletRequest request) {
        return errorResponse(HttpStatus.CONFLICT, "IDEMPOTENCY_MISMATCH", exception.getMessage(), request.getRequestURI());
    }

    @ExceptionHandler(TaskConflictException.class)
    public ResponseEntity<ApiErrorResponse> handleTaskConflict(TaskConflictException exception, HttpServletRequest request) {
        return errorResponse(HttpStatus.CONFLICT, "TASK_CONFLICT", exception.getMessage(), request.getRequestURI());
    }
    private ResponseEntity<ApiErrorResponse> errorResponse(HttpStatus status, String code, String message, String path) {
        ApiErrorResponse body = new ApiErrorResponse(code, message, status.value(), path, Instant.now());
        return ResponseEntity.status(status).body(body);
    }

    private String fieldValidationMessage(FieldError error) {
        return error.getField() + ": " + error.getDefaultMessage();
    }
}
