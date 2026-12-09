package com.example.triage.identity.application;

import com.example.triage.identity.domain.Role;
import com.example.triage.identity.domain.User;
import com.example.triage.identity.infrastructure.UserRepository;
import com.example.triage.shared.exception.DuplicateResourceException;

import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import com.example.triage.shared.exception.ResourceNotFoundException;
import java.nio.charset.StandardCharsets;
import java.util.Locale;

@Service
public class AgentAccountService {

        private final UserRepository userRepository;
        private final PasswordEncoder passwordEncoder;

        public AgentAccountService(
                        UserRepository userRepository,
                        PasswordEncoder passwordEncoder) {
                this.userRepository = userRepository;
                this.passwordEncoder = passwordEncoder;
        }

        @Transactional
        public User createAgentAccount(
                        String name,
                        String email,
                        String password) {

                verifyAdminAccess();

                validateAccountDetails(name, email, password);

                String normalizedEmail = email.trim().toLowerCase(Locale.ROOT);

                if (userRepository.existsByEmail(normalizedEmail)) {
                        throw new DuplicateResourceException(
                                        "Email is already registered");
                }

                String passwordHash = passwordEncoder.encode(password);

                User agent = new User(
                                name.trim(),
                                normalizedEmail,
                                passwordHash,
                                Role.AGENT);

                return userRepository.save(agent);
        }

        // Update Agent Enable Status
        @Transactional
        public User updateAgentEnabledStatus(
                        Long userId,
                        boolean enabled) {

                verifyAdminAccess();

                User agent = userRepository.findById(userId)
                                .filter(user -> user.getRole() == Role.AGENT)
                                .orElseThrow(() -> new ResourceNotFoundException(
                                                "Agent account not found"));

                if (enabled) {
                        agent.enable();
                } else {
                        agent.disable();
                }

                return agent;
        }

        private void verifyAdminAccess() {

                Authentication authentication = SecurityContextHolder.getContext()
                                .getAuthentication();

                if (authentication == null
                                || !authentication.isAuthenticated()
                                || authentication.getAuthorities()
                                                .stream()
                                                .noneMatch(authority -> authority.getAuthority()
                                                                .equals("ROLE_ADMIN"))) {

                        throw new AccessDeniedException(
                                        "Only administrators can create agent accounts");
                }
        }

        private void validateAccountDetails(
                        String name,
                        String email,
                        String password) {

                if (name == null
                                || name.isBlank()
                                || name.trim().length() > 100) {

                        throw new IllegalArgumentException(
                                        "Agent name must contain between 1 and 100 characters");
                }

                if (email == null
                                || email.isBlank()
                                || email.trim().length() > 150) {

                        throw new IllegalArgumentException(
                                        "A valid agent email is required");
                }

                if (password == null
                                || password.isBlank()
                                || password.length() < 8
                                || password.getBytes(StandardCharsets.UTF_8).length > 72) {

                        throw new IllegalArgumentException(
                                        "Password must contain at least 8 characters "
                                                        + "and must not exceed 72 UTF-8 bytes");
                }
        }
}