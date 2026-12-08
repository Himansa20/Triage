
package com.example.triage.identity.application;

import com.example.triage.identity.domain.Role;
import com.example.triage.identity.domain.User;
import com.example.triage.identity.infrastructure.UserRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class CustomerLookupService {

    private final UserRepository userRepository;

    public CustomerLookupService(UserRepository userRepository) {
        this.userRepository = userRepository;
    }

    @Transactional(readOnly = true)
    public User findActiveCustomerByEmail(String email) {

        User user = userRepository.findByEmail(email)
                .orElseThrow(() ->
                        new IllegalArgumentException("Customer not found")
                );

        if (!user.isEnabled() || user.getRole() != Role.CUSTOMER) {
            throw new IllegalArgumentException(
                    "An active customer account is required"
            );
        }

        return user;
    }
}
