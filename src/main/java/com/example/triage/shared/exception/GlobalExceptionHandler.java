package com.example.triage.shared.exception;

import jakarta.servlet.http.HttpServletRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.core.AuthenticationException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import org.springframework.web.server.ResponseStatusException;

import com.example.triage.ticket.domain.TicketLifecycleConflictException;
import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;

import org.springframework.dao.OptimisticLockingFailureException;
import jakarta.persistence.OptimisticLockException;

@RestControllerAdvice
public class GlobalExceptionHandler {
        private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

        @ExceptionHandler(ResourceNotFoundException.class)
        public ResponseEntity<ErrorResponse> handleResourceNotFound(
                        ResourceNotFoundException exception,
                        HttpServletRequest request) {

                return buildErrorResponse(
                                HttpStatus.NOT_FOUND,
                                exception.getMessage(),
                                request);
        }

        @ExceptionHandler(TicketLifecycleConflictException.class)
        public ResponseEntity<ErrorResponse> handleTicketLifecycleConflict(
                        TicketLifecycleConflictException exception,
                        HttpServletRequest request) {

                return buildErrorResponse(
                                HttpStatus.CONFLICT,
                                exception.getMessage(),
                                request);
        }

        @ExceptionHandler(DuplicateResourceException.class)
        public ResponseEntity<ErrorResponse> handleDuplicateResource(
                        DuplicateResourceException exception,
                        HttpServletRequest request) {

                return buildErrorResponse(
                                HttpStatus.CONFLICT,
                                exception.getMessage(),
                                request);
        }

        @ExceptionHandler(InvalidCredentialsException.class)
        public ResponseEntity<ErrorResponse> handleInvalidCredentials(
                        InvalidCredentialsException exception,
                        HttpServletRequest request) {

                return buildErrorResponse(
                                HttpStatus.UNAUTHORIZED,
                                exception.getMessage(),
                                request);
        }

        @ExceptionHandler(MethodArgumentNotValidException.class)
        public ResponseEntity<ErrorResponse> handleValidationException(
                        MethodArgumentNotValidException exception,
                        HttpServletRequest request) {

                String message = exception.getBindingResult()
                                .getFieldErrors()
                                .stream()
                                .map(error -> error.getField() + ": "
                                                + error.getDefaultMessage())
                                .collect(Collectors.joining("; "));

                return buildErrorResponse(
                                HttpStatus.BAD_REQUEST,
                                message,
                                request);
        }

        @ExceptionHandler(HttpMessageNotReadableException.class)
        public ResponseEntity<ErrorResponse> handleUnreadableMessage(
                        HttpMessageNotReadableException exception,
                        HttpServletRequest request) {

                return buildErrorResponse(
                                HttpStatus.BAD_REQUEST,
                                "Invalid or malformed request body",
                                request);
        }

        @ExceptionHandler(Exception.class)
        public ResponseEntity<ErrorResponse> handleUnexpectedException(
                        Exception exception,
                        HttpServletRequest request) throws Exception {

                if (exception instanceof org.springframework.web.ErrorResponse
                                || exception instanceof AccessDeniedException
                                || exception instanceof AuthenticationException) {
                        throw exception;
                }

                log.error(
                                "Unexpected error while processing {} {}",
                                request.getMethod(),
                                request.getRequestURI(),
                                exception);

                return buildErrorResponse(
                                HttpStatus.INTERNAL_SERVER_ERROR,
                                "An unexpected error occurred",
                                request);
        }

        private ResponseEntity<ErrorResponse> buildErrorResponse(
                        HttpStatus status,
                        String message,
                        HttpServletRequest request) {

                ErrorResponse response = new ErrorResponse(
                                LocalDateTime.now(),
                                status.value(),
                                status.getReasonPhrase(),
                                message,
                                request.getRequestURI());

                return ResponseEntity.status(status).body(response);
        }

        @ExceptionHandler(ResponseStatusException.class)
        public ResponseEntity<Map<String, Object>> handleResponseStatusException(
                        ResponseStatusException exception,
                        HttpServletRequest request) {
                int statusCode = exception.getStatusCode().value();

                HttpStatus status = HttpStatus.resolve(statusCode);

                String error = status != null
                                ? status.getReasonPhrase()
                                : "HTTP Error";

                String message = exception.getReason();

                if (message == null || message.isBlank()) {
                        message = error;
                }

                if (statusCode >= 500) {
                        message = "An unexpected error occurred";
                }

                Map<String, Object> response = new LinkedHashMap<>();

                response.put(
                                "timestamp",
                                LocalDateTime.now());

                response.put("status", statusCode);
                response.put("error", error);
                response.put("message", message);
                response.put("path", request.getRequestURI());

                return ResponseEntity
                                .status(exception.getStatusCode())
                                .body(response);
        }

        @ExceptionHandler({
                        OptimisticLockingFailureException.class,
                        OptimisticLockException.class
        })
        public ResponseEntity<Map<String, Object>> handleOptimisticLockingException(
                        Exception exception,
                        HttpServletRequest request) {
                Map<String, Object> response = new LinkedHashMap<>();

                response.put(
                                "timestamp",
                                LocalDateTime.now());

                response.put("status", 409);
                response.put("error", "Conflict");

                response.put(
                                "message",
                                "The resource was modified by another request. "
                                                + "Refresh and try again.");

                response.put(
                                "path",
                                request.getRequestURI());

                return ResponseEntity
                                .status(HttpStatus.CONFLICT)
                                .body(response);
        }

}