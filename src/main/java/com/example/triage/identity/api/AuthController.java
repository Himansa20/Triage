
package com.example.triage.identity.api;

import com.example.triage.identity.api.dto.AuthResponse;
import com.example.triage.identity.api.dto.LoginRequest;
import com.example.triage.identity.api.dto.RegisterRequest;
import com.example.triage.identity.application.AuthService;
import com.example.triage.identity.domain.User;
import com.example.triage.identity.infrastructure.JwtService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/auth")
public class AuthController {

        private final AuthService authService;
        private final JwtService jwtService;

        public AuthController(
                        AuthService authService,
                        JwtService jwtService) {
                this.authService = authService;
                this.jwtService = jwtService;
        }

        @PostMapping("/register")
        public ResponseEntity<AuthResponse> register(
                        @Valid @RequestBody RegisterRequest request) {
                User user = authService.register(
                                request.name(),
                                request.email(),
                                request.password());

                return ResponseEntity
                                .status(HttpStatus.CREATED)
                                .body(createAuthResponse(user));
        }

        @PostMapping("/login")
        public ResponseEntity<AuthResponse> login(
                        @Valid @RequestBody LoginRequest request) {
                User user = authService.authenticate(
                                request.email(),
                                request.password());

                return ResponseEntity.ok(createAuthResponse(user));
        }

        private AuthResponse createAuthResponse(User user) {

                String token = jwtService.generateToken(
                                user.getId(),
                                user.getEmail(),
                                user.getRole().name());

                return new AuthResponse(
                                token,
                                "Bearer",
                                user.getId(),
                                user.getName(),
                                user.getEmail(),
                                user.getRole().name());
        }
}
