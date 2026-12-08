
package com.example.triage.identity.application;

import com.example.triage.identity.api.dto.LoginRequest;
import com.example.triage.identity.domain.Role;
import com.example.triage.identity.domain.User;
import com.example.triage.identity.infrastructure.UserRepository;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Locale;

import com.example.triage.shared.exception.DuplicateResourceException;
import com.example.triage.shared.exception.InvalidCredentialsException;

@Service
public class AuthService {

        private final UserRepository userRepository;
        private final PasswordEncoder passwordEncoder;

        public AuthService(
                        UserRepository userRepository,
                        PasswordEncoder passwordEncoder) {
                this.userRepository = userRepository;
                this.passwordEncoder = passwordEncoder;
        }

        @Transactional
        public User register(String name, String email, String password) {

                String normalizedEmail = email.trim().toLowerCase(Locale.ROOT);

                if (userRepository.existsByEmail(email)) {
                        throw new DuplicateResourceException(
                                        "Email is already registered");
                }

                String hashedPassword = passwordEncoder.encode(password);

                User user = new User(
                                name.trim(),
                                normalizedEmail,
                                hashedPassword,
                                Role.CUSTOMER);

                return userRepository.save(user);
        }

        @Transactional(readOnly = true)
        public User authenticate(String email, String password) {

                String normalizedEmail = email.trim()
                                .toLowerCase(Locale.ROOT);

                User user = userRepository.findByEmail(normalizedEmail)
                                .orElseThrow(() -> new InvalidCredentialsException(
                                                "Invalid email or password"));

                if (!user.isEnabled()) {
                        throw new InvalidCredentialsException(
                                        "Invalid email or password");
                }

                if (!passwordEncoder.matches(
                                password,
                                user.getPasswordHash())) {

                        throw new InvalidCredentialsException(
                                        "Invalid email or password");
                }

                return user;
        }
}
