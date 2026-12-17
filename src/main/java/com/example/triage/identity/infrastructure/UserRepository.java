
package com.example.triage.identity.infrastructure;

import com.example.triage.identity.domain.User;
import org.springframework.data.jpa.repository.JpaRepository;
import com.example.triage.identity.domain.Role;
import java.util.Optional;

public interface UserRepository extends JpaRepository<User, Long> {

    Optional<User> findByEmail(String email);

    boolean existsByEmail(String email);

    boolean existsByRole(Role role);

}
