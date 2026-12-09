package com.example.triage.identity.application;

import com.example.triage.identity.domain.Role;
import com.example.triage.identity.domain.User;
import com.example.triage.identity.infrastructure.AdminBootstrapProperties;
import com.example.triage.identity.infrastructure.UserRepository;

import jakarta.validation.Validator;
import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.util.Locale;

@Service
public class AdminBootstrapService {

    private static final Logger log = LoggerFactory.getLogger(AdminBootstrapService.class);

    private final UserRepository userRepository;
    private final PasswordEncoder passwordEncoder;
    private final AdminBootstrapProperties properties;
    private final Validator validator;

    public AdminBootstrapService(
            UserRepository userRepository,
            PasswordEncoder passwordEncoder,
            AdminBootstrapProperties properties,
            Validator validator) {
        this.userRepository = userRepository;
        this.passwordEncoder = passwordEncoder;
        this.properties = properties;
        this.validator = validator;
    }

    @Transactional
    public void provisionInitialAdmin() {

        if (!properties.isEnabled()) {
            return;
        }

        if (userRepository.existsByRole(Role.ADMIN)) {

            log.info(
                    "Admin bootstrap skipped: an administrator already exists");

            return;
        }

        validateCredentials();

        String normalizedName = properties.getName().trim();

        String normalizedEmail = properties.getEmail()
                .trim()
                .toLowerCase(Locale.ROOT);

        if (userRepository.existsByEmail(normalizedEmail)) {

            throw new IllegalStateException(
                    "Admin bootstrap failed: configured email is already registered");
        }

        String passwordHash = passwordEncoder.encode(
                properties.getPassword());

        User admin = new User(
                normalizedName,
                normalizedEmail,
                passwordHash,
                Role.ADMIN);

        userRepository.saveAndFlush(admin);

        log.info("Initial administrator account prepared successfully");
    }

    private void validateCredentials() {

        String name = properties.getName();
        String email = properties.getEmail();
        String password = properties.getPassword();

        if (name == null
                || name.isBlank()
                || name.trim().length() > 100) {

            throw new IllegalStateException(
                    "Admin bootstrap requires a valid administrator name");
        }

        EmailValidation emailValidation = new EmailValidation(
                email == null ? null : email.trim());

        if (!validator.validate(emailValidation).isEmpty()) {

            throw new IllegalStateException(
                    "Admin bootstrap requires a valid email address");
        }

        if (password == null
                || password.isBlank()
                || password.codePointCount(0, password.length()) < 15) {

            throw new IllegalStateException(
                    "Admin bootstrap password must contain at least 15 characters");
        }

        if (password.getBytes(StandardCharsets.UTF_8).length > 72) {

            throw new IllegalStateException(
                    "Admin bootstrap password must not exceed 72 UTF-8 bytes");
        }
    }

    private record EmailValidation(

            @NotBlank @Email @Size(max = 150) String email

    ) {
    }
}